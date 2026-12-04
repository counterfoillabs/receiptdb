<!-- Rendered by scripts/reference.py from the code; edit the code, then re-run it. -->
# Configuration reference

Everything is configured with environment variables. In the quick-start kit they live in
`deploy/quickstart/.env`, and every `RECEIPTDB_*` line there reaches the server (the compose file loads it as `env_file`).
Four are the kit's own, read by Docker Compose and never by the server: `RECEIPTDB_IMAGE` and `RECEIPTDB_VERSION`
(the image `setup.sh` chose) and `RECEIPTDB_PORT` and `RECEIPTDB_PG_PORT` (the host ports, 8321 and 54329);
`receipt config check` leaves them alone.

Every variable below is defined once, in `receiptdb.config`, and read through it by the server, the CLI,
the MCP server and Enterprise, so a setting means the same thing wherever it is read. The rules: an
empty value counts as unset (the default applies); switches take `on` or `off` (also `1`/`0`,
`true`/`false`, `yes`/`no`); choices and switches are case-insensitive; a value that doesn't parse
(`RECEIPTDB_POOL_SIZE=ten`, `RECEIPTDB_POOLER=statement`) stops the start with a message naming the
variable, rather than silently meaning its default.

**Secrets from files.** Every secret setting can be read from a file instead: `NAME_FILE` holding a path
means the value is the file's contents, without its trailing newline (the Docker and Kubernetes convention, and
what Vault Agent and the Secrets Store CSI driver write; [ops/security.md](ops/security.md#secrets-from-vault)). It
holds for every variable this page calls a secret, Community's and Enterprise's and the other services' alike
(`RECEIPTDB_DSN_FILE`, `RECEIPTDB_API_KEY_FILE`, `RECEIPTDB_LICENSE_FILE`, `RECEIPTDB_MASTER_KEY_FILE`,
`ANTHROPIC_API_KEY_FILE`, `VAULT_TOKEN_FILE`, ...), and for no other: `RECEIPTDB_SIGNING_KEY` is a path already.
Setting both a variable and its `_FILE` is an error. The connection strings (`RECEIPTDB_DSN`,
`RECEIPTDB_DIRECT_DSN`, `RECEIPTDB_KEYSTORE_DSN`) are read from their file at each new connection, so a password
rotated in the file reaches the next connection without a restart; the Enterprise connectors' tokens
(`GOOGLE_ACCESS_TOKEN`, `GRAPH_ACCESS_TOKEN`, `SHAREPOINT_ACCESS_TOKEN`, `SLACK_BOT_TOKEN`, `CONFLUENCE_API_TOKEN`, `AZURE_STORAGE_ACCESS_TOKEN`) are read from their file again
whenever the source answers 401 (Slack: says the token is invalid), and the object stores' keys (`AWS_*`,
`AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_KEY`) at every request, so a rotated token reaches a running sync; every other file is read when the value
is, which for the server means at its start (a rotated API key or licence still needs a rollout). `--dsn` on the
command line wins over `RECEIPTDB_DSN_FILE`.

## Checking the configuration

    receipt config check              # every setting, secrets redacted, plus the database
    receipt config check --offline    # without connecting
    receipt config check --json

`receipt config check` parses every setting, prints each with its source (set, file or default) and secrets
redacted (a DSN keeps everything but its password), and reports the combinations that don't work
together: a transaction pooler without `RECEIPTDB_DIRECT_DSN`, a webhook URL without its secret, an
OIDC issuer without an audience, a signing key file that doesn't exist, a `RECEIPTDB_*` name that isn't
a setting (a typo would otherwise mean its default), a `_FILE` that can't be read or is set beside its variable, a
`_FILE` for a setting that has none (`AWS_REGION_FILE`: not read),
the Vault settings a Vault-held master key needs ([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault)), and the warnings the server logs at start (no API
key, no subject secret). Unless `--offline`, it then connects to `RECEIPTDB_DSN` as the server would
and reports the PostgreSQL and pgvector versions, the schema's version against this release's, and the
pooler probe the server runs at start ([ops/postgres.md](ops/postgres.md#connection-poolers)), and whether a
synchronous standby confirms each commit (`replication`; it warns, as the server's start does, when commits don't wait
for one: `synchronous_commit` off or local, or streaming standbys none of which is synchronous,
[ops/postgres.md](ops/postgres.md#high-availability)); it warns on a live
retention requirement with no records of its kind yet (a misnamed kind defers nothing); it creates
nothing. Exit status 1 when anything is an error, so it can gate a deployment.

A URL setting is printed cut to its scheme, host and port, its path as a number of segments, and `?…` or `#…` for a
query or a fragment (`https://hec.example:8088/…(2 segments)?…`): a receiver's credential rides in the user part, the
query or the path (a Slack webhook's), and this output is pasted into tickets too. A value that isn't an `http`,
`https`, `tcp`, `tls` or `udp` URL with a host (`user:pass@host:8088`) is printed as `set (not shown: …)`.

## What the support bundle shows of each setting

The support bundle ([ops/monitoring.md](ops/monitoring.md#the-support-bundle)) shows every setting by a class written beside
it in `receiptdb.config`, which a new setting can't be added without:

- **present**: only whether it is set, where from (`environment`, `file`, `default`) and whether the value ends in
  whitespace (a `_FILE`'s common fault); a list that isn't secret, its item count; never the value nor its length. Every secret on this page,
  and these, which name a person, an account or a group: `CONFLUENCE_EMAIL`, `RECEIPTDB_EE_PUBLIC_KEY`, `RECEIPTDB_LAKERA_PROJECT_ID`, `RECEIPTDB_LANGFUSE_PUBLIC_KEY`, `RECEIPTDB_MASTER_KEY_AZURE_KEY_ID`, `RECEIPTDB_MASTER_KEY_GCP_KMS_KEY`, `RECEIPTDB_MASTER_KEY_KMS_KEY_ID`, `RECEIPTDB_MASTER_KEY_VAULT_KEY`, `RECEIPTDB_MCP_PRINCIPALS`, `RECEIPTDB_MCP_USER`, `RECEIPTDB_OIDC_ADMIN_GROUPS`, `RECEIPTDB_OIDC_AUDIENCE`, `RECEIPTDB_OIDC_AUDIT_GROUPS`, `RECEIPTDB_OIDC_CLIENT_ID`, `RECEIPTDB_OIDC_WRITE_GROUPS`, `RECEIPTDB_ONETRUST_CLIENT_ID`, `RECEIPTDB_OPENLINEAGE_OWNERS`, `RECEIPTDB_TRANSCEND_PUBLIC_KEY`, `RECEIPTDB_VAULT_ROLE_ID`.
- **url**: the scheme, the host and the port, the path as its number of segments, and whether a query and a fragment
  are there, as `config check` prints them above; a value that isn't such a URL is shown as **present**: `CONFLUENCE_URL`, `OPENAI_BASE_URL`, `RECEIPTDB_AUTHZ_URL`, `RECEIPTDB_EMBED_BASE_URL`, `RECEIPTDB_LAKERA_URL`, `RECEIPTDB_LANGFUSE_URL`, `RECEIPTDB_MODEL_BASE_URL`, `RECEIPTDB_OIDC_ISSUER`, `RECEIPTDB_ONETRUST_URL`, `RECEIPTDB_OPENLINEAGE_URL`, `RECEIPTDB_PHOENIX_URL`, `RECEIPTDB_PII_URL`, `RECEIPTDB_SCAN_HTTP_URL`, `RECEIPTDB_SIEM_OTLP_URL`, `RECEIPTDB_SIEM_SPLUNK_URL`, `RECEIPTDB_SIEM_SYSLOG_URL`, `RECEIPTDB_TRANSCEND_SOMBRA_URL`, `RECEIPTDB_WEBHOOK_URL`, `VAULT_ADDR`.
- **value**: as configured: every other setting.

## The settings by area

One table per area. **Secret**: keep it in a secrets manager rather than an image or a chart's values ([ops/security.md](ops/security.md#secrets-and-configuration)),
as you would the file `RECEIPTDB_SIGNING_KEY` names; a row naming several settings lists those that are. **Edition**: `Enterprise` settings apply only to
ReceiptDB Enterprise ([enterprise/README.md](enterprise/README.md) says how each feature behaves); Community's apply in both. See [ops/deploy.md](ops/deploy.md) for production sizing, TLS and backups.

- [Database and connections](#database-and-connections)
- [The server process](#the-server-process)
- [Authentication and rate limits](#authentication-and-rate-limits)
- [Groups from an authorization engine](#groups-from-an-authorization-engine)
- [The model](#the-model)
- [Embeddings and the search index](#embeddings-and-the-search-index)
- [Importing](#importing)
- [Scanning new sources](#scanning-new-sources)
- [Personal-data detection](#personal-data-detection)
- [Erasure and its keys](#erasure-and-its-keys)
- [HashiCorp Vault](#hashicorp-vault)
- [Logs, metrics and tracing](#logs-metrics-and-tracing)
- [The audit log](#the-audit-log)
- [Webhooks](#webhooks)
- [Answers in Langfuse and Phoenix](#answers-in-langfuse-and-phoenix)
- [Lineage in a data catalog](#lineage-in-a-data-catalog)
- [Data-subject requests](#data-subject-requests)
- [MCP server](#mcp-server)
- [Connectors and the live recheck](#connectors-and-the-live-recheck)
- [Development](#development)

## Database and connections

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_DSN` | `postgresql://receipt:receipt@localhost:54329/receipt` | yes | Community | PostgreSQL (16 or 17, with pgvector 0.8.2 or later; [ops/deploy.md](ops/deploy.md#supported-versions)) connection string. Every connection asks for `target_session_attrs=read-write`, `connect_timeout=5` and `tcp_user_timeout=120000` unless it sets them ([ops/postgres.md](ops/postgres.md#high-availability)) |
| `RECEIPTDB_DIRECT_DSN` | none | yes | Community | A connection that bypasses the pooler, for the work that needs a session of its own (the list: [ops/postgres.md](ops/postgres.md#connection-poolers)). Required with `RECEIPTDB_POOLER=transaction`. It must reach the database `RECEIPTDB_DSN` does and follow it through a failover or a restore (the HA manager's read-write service, or every node with `target_session_attrs=read-write`): the server refuses to start when it reaches another, and checks again every 15 s (`receiptdb_database_direct_dsn_matches`) |
| `RECEIPTDB_SCHEMA` | `receipt` |  | Community | Postgres schema holding the tables, a lowercase identifier (letters, digits and `_`, at most 63). `receipt` and `receipt-ee` read it too (`--schema` overrides it, under the same rule) |
| `RECEIPTDB_POOL_SIZE` | `10` |  | Community | Database connections per server process, and how many requests it serves at once; more wait their turn. Requests that write (and the change feed's `GET /v1/events`) take at most all but a fifth of them, at least one where the pool is two or more, so reads still answer while writes wait on the database ([ops/postgres.md](ops/postgres.md#high-availability)): a pool of 2 serves one write at a time |
| `RECEIPTDB_POOL_TIMEOUT` | `10` |  | Community | Seconds a request waits for its turn before a 503 with `Retry-After` |
| `RECEIPTDB_POOL_MAX_LIFETIME` | `3600` |  | Community | Seconds a pooled connection (the server's, the key store's) is kept before it is replaced by a new one, which reads a file-backed DSN afresh |
| `RECEIPTDB_POOLER` | `session` |  | Community | How `RECEIPTDB_DSN` is pooled: `session` (or `none`) for direct connections or a session-mode pooler; `transaction` behind a transaction-mode pooler, which needs `RECEIPTDB_DIRECT_DSN` too. What each mode does and costs: [ops/postgres.md](ops/postgres.md#connection-poolers) |
| `RECEIPTDB_STATUS_COUNTS_INTERVAL` | `300` |  | Community | Seconds between the exact counts `GET /v1/status` serves (records by status and kind, the search index's `vectors`, `retired` and `to_retire`) once a ledger's records or vectors table is past 16 MB: each count scans its tables, so a status call serves the last one (`counted_at`, `counts_age_s`) and queues the next when it is older than this. `RECEIPTDB_STATUS_COUNTS_WORKERS` count the queue, one tenant at a time each, and nothing is counted while nobody polls status. Each server process counts on its own, so `counted_at` can differ between workers and replicas. Before a ledger's first count is in, `counts` is `pending`, with the planner's row estimates. Under 16 MB, or with `0`, every status call counts ([ops/monitoring.md](ops/monitoring.md)) |
| `RECEIPTDB_STATUS_COUNTS_WORKERS` | `1` |  | Community | Background counts for `GET /v1/status` (`RECEIPTDB_STATUS_COUNTS_INTERVAL`) each server process runs at once, each on a direct connection of its own with a 60 s statement timeout and a 5 s lock timeout (`RECEIPTDB_STATEMENT_TIMEOUT` and `RECEIPTDB_LOCK_TIMEOUT` where higher), each a statement's: a count is two scans, so it can take about twice that; a count that fails is reported in `counts_error` and tried again at the next poll a minute later |
| `RECEIPTDB_INCARNATION_CHECK_SECONDS` | `5` |  | Community | Seconds between the server's reads of the database's incarnation (one row, through the pool): a crash restart, failover or physical restore makes a new one, and every sealed ledger's search copy is then rebuilt without waiting for a search ([ops/postgres.md](ops/postgres.md#after-a-crash-failover-or-restore)) |
| `RECEIPTDB_PREPARE_WORKERS` | `2` |  | Community | Ledgers each server process prepares at once in the background, each on a connection of its own: converting one to sealed vectors, or rebuilding its search copy after a crash, failover or restore |
| `RECEIPTDB_STATEMENT_TIMEOUT` | `30` (server) |  | Community | Seconds one statement may run in a request; over it, 503 `StatementTimeout` with `Retry-After`. The CLI, scripts and the server's own session work (`Ledger.connect`) have no limit unless this is set, except `receipt-ee sync`, whose connection starts at 300; `0` means none |
| `RECEIPTDB_LOCK_TIMEOUT` | `5` (server) |  | Community | Seconds a statement waits for a lock another request holds; over it, 503 `Busy` with `Retry-After`. `receipt-ee sync`'s connection starts at 30: over it, that document fails and is retried next pass |
| `RECEIPTDB_IDLE_IN_TRANSACTION_TIMEOUT` | `60` (server) |  | Community | Seconds a session may sit idle inside a transaction before Postgres ends it (a request stuck between statements); the request gets a 503 and the pool replaces the connection |
| `RECEIPTDB_CASCADE_TIMEOUT` | `600` (server) |  | Community | The separate ceiling for the operations that walk the derivation graph (retract, supersede, quarantine, `mark_stale`, erase, relabel): they may outlast a statement. Each of the cascade's statements has it as its timeout, and a batched cascade (a retraction's, a large relabel's) also checks the time since it began between its batches, so a cascade of many statements stops at it too. Over it, the cascade rolls back and the request gets 504 `CascadeTimeout` saying so. `receipt-ee sync`'s relabels and retractions have it too, at 600 unless this is set: over it, that document fails and is retried next pass |
| `RECEIPTDB_CASCADE_SLOTS` | `4` |  | Community | Large cascades (a retract, supersede, quarantine, `mark_stale`, erase or relabel of more than 20,000 records) running against the database at once, across every process and replica: each takes a slot (a transaction-scoped advisory lock) for its transaction. Beyond it a large cascade is refused at once with nothing changed, 503 `CascadeBusy` with `Retry-After`; the CLI waits for a slot. Set it the same everywhere (the bound is the largest setting) and below `RECEIPTDB_POOL_SIZE`, so large cascades never hold a worker's whole pool ([ops/scaling.md](ops/scaling.md#sizing)) |
| `RECEIPTDB_RELABEL_INLINE` | `20000` |  | Community | The most descendants a relabel labels in memory, which is faster than the staged path but holds every one's labels in the process while it runs; a relabel of more than 20,000 needs an inline slot too (`RECEIPTDB_RELABEL_INLINE_SLOTS`). Larger ones, and those that find no slot, take the staged path (bounded memory) at once |
| `RECEIPTDB_RELABEL_INLINE_SLOTS` | `1` |  | Community | Relabels of more than 20,000 descendants one process labels in memory at once; the rest take the staged path at once. Worst case a process holds `RECEIPTDB_RELABEL_INLINE` × this descendants' labels in memory |
| `RECEIPTDB_RELABEL_TEMP_BUFFERS` | `256` |  | Community | Megabytes of Postgres `temp_buffers` a staged relabel gives its session, at most, so the stage of its descendants stays in the database server's memory (about 300 bytes a descendant): raised only where the session hasn't used a temporary table yet, never behind `RECEIPTDB_POOLER=transaction`; the server holds it until that session ends. `0` leaves Postgres's setting ([ops/postgres.md](ops/postgres.md#temp-buffers)) |
| `RECEIPTDB_CONTROL_SCHEMA` | `receipt_control` |  | Enterprise | Schema for tenants, API keys, SCIM tokens, quotas and usage (default `receipt_control`). Set it before the first start; changing it later starts an empty control plane |
| `RECEIPTDB_TENANT_SCHEMA_PREFIX` | `t_` |  | Enterprise | Default `t_`, so tenant `acme` is `t_acme`: the prefix of each tenant's schema, for tenants created afterwards ([enterprise/tenants.md](enterprise/tenants.md#a-tenants-schema-past-63-bytes), [ending a tenant](enterprise/tenants.md#ending-a-tenant)) |

## The server process

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_CORS_ORIGINS` | none |  | Community | Comma-separated origins a browser page may call the API from, e.g. `https://app.example.com`. Unset sets no `Access-Control-*` header. A listed origin gets its preflights answered and the header on its responses (no credentials: the API takes a bearer header only). `*` is refused at start while `RECEIPTDB_API_KEY` or Enterprise authentication is set. The key still must not live in a browser ([building-on-the-api.md](building-on-the-api.md#calling-from-another-origin)) |
| `RECEIPTDB_WORKERS` | `1` |  | Community | Server processes started by `receipt serve` (`--workers` overrides it): one per vCPU. Each has its own pool, so size `max_connections` for workers × pool × replicas ([ops/scaling.md](ops/scaling.md#sizing)) |
| `RECEIPTDB_PIN_WORKERS` | `auto` |  | Community | Under `receipt serve`, each worker pins itself to its own `RECEIPTDB_PIN_CORES` cores of the CPUs the server was given, SMT siblings together. Nothing is pinned when the set is that small already (one core, at the default), under a CPU quota on the whole machine (a container limited by `--cpus` or a Kubernetes CPU limit without the static CPU manager), or off Linux. `off` leaves the workers wherever the kernel puts them: for several servers or other busy processes on one host without cpusets ([ops/scaling.md](ops/scaling.md#sizing)) |
| `RECEIPTDB_PIN_CORES` | `1` |  | Community | Cores per worker when `RECEIPTDB_PIN_WORKERS` pins them; fewer when the CPUs don't stretch to every worker |
| `RECEIPTDB_ROOT_PATH` | none |  | Community | The path prefix a reverse proxy serves the API under and strips before forwarding, e.g. `/receiptdb` (`receipt serve --root-path` overrides it): the API's own links and the explorer use it ([ops/deploy.md](ops/deploy.md#behind-a-path-prefix)) |
| `RECEIPTDB_TENANT_SHARE` | half the pool size |  | Community | Most requests one Enterprise tenant may have in flight per process; beyond it the tenant's requests get 503 with `Retry-After` at once, so a tenant whose requests are blocked never holds every gate slot. The default schema's key isn't a tenant |
| `RECEIPTDB_MAX_BODY_BYTES` | `16777216` (16 MiB) |  | Community | Largest request body; bigger ones get 413 before anything reads them. Fixed caps besides: vectors of at most 16,000 floats, batches (`/v1/records/batch`, `/v1/embeddings`) of at most 1,000 items, `descendants` pages of at most 500 records, answers (`/v1/answers`, `/v1/followups/{answer_id}/reanswer`, `/v1/cache/store`, the MCP tool `record_answer`) of at most 250,000 characters (422 beyond) |
| `RECEIPTDB_BODY_TIMEOUT` | `60` |  | Community | Seconds a request's body may take to arrive whole, from the request's arrival; a slower one gets 408. A request takes its turn (a database connection) only once its body is whole, so a client that sends its body slowly or never finishes it holds no turn. The whole body, not each read: a body of `RECEIPTDB_MAX_BODY_BYTES` needs about 2.2 Mbit/s at the defaults, so raise the two together for large bodies over slow links. A proxy that buffers a request before it forwards it sends the body at once |
| `RECEIPTDB_BODY_BUFFERS` | `128` |  | Community | Most request bodies one process reads at once, before their requests take a turn. A newcomer past it is not turned away: a body still arriving gets 408 instead, so slow uploads can't keep out requests that send their bodies promptly. The one that gives way is the oldest of the client address holding the most places, so a flood from one address displaces itself, not another client's large upload |
| `RECEIPTDB_BODY_BUFFER_BYTES` | `134217728` (128 MiB) |  | Community | Most bytes one process holds in request bodies that are still arriving or are whole and waiting their turn (never less than `RECEIPTDB_MAX_BODY_BYTES`); the bodies of the `RECEIPTDB_POOL_SIZE` requests being served come on top. Past it bodies still arriving get 408, the oldest of the client address holding the most bytes first; when the bytes are held by whole bodies waiting their turn, the newcomer gets 503 with `Retry-After` |
| `RECEIPTDB_API_DOCS` | on; off beside Enterprise's explorer |  | Community | FastAPI's `/docs` and `/redoc`, and `/openapi.json` without a key. `off` removes the two pages and puts `/openapi.json` behind the API's authentication (a key with `read` in Enterprise): they hold the API's shape, no data, and [http-api.md](http-api.md) is the reference. Unset, they are on, except with Enterprise's explorer (`ui`) licensed, which turns them off because the pages load Swagger from a CDN onto the origin whose tabs hold the token; `on` brings them back there |
| `RECEIPTDB_LICENSE` | none | yes | Enterprise | Licence key. Without it, Enterprise installs but only Community features run |
| `RECEIPTDB_UI_IDLE_TIMEOUT` | `1800` |  | Enterprise | Seconds the explorer keeps a signed-in tab's key without a click, a key press or a request (default 1800, at least 60); then it forgets the key and asks again. The key is kept in that tab only ([enterprise/explorer.md](enterprise/explorer.md)) |

Port and bind address are `receipt serve --host --port` (default `127.0.0.1:8321`; the images use
`0.0.0.0:8321` inside the container).

## Authentication and rate limits

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_API_KEY` | none | yes | Community | Bearer key with full access to the default schema. Required to serve beyond `localhost` unless Enterprise scoped keys or SSO are set up. At least 32 characters (`openssl rand -hex 32`): a shorter one is a warning |
| `RECEIPTDB_API_KEY_PREVIOUS` | none | yes | Community | The key being rotated out: accepted beside `RECEIPTDB_API_KEY` until `_UNTIL`, acting as the API key does. Needs `RECEIPTDB_API_KEY` and `_UNTIL`, and must differ from the key. A rotation: set the new key and this one, roll the replicas, move the clients, remove this and roll again ([ops/security.md](ops/security.md#rotating-the-api-key)) |
| `RECEIPTDB_API_KEY_PREVIOUS_UNTIL` | none |  | Community | When the previous key stops being accepted: an RFC 3339 time with its offset (`2026-11-01T12:00:00Z`), at most 7 days ahead. A start after it starts and warns, the previous key refused |
| `RECEIPTDB_RATE_LIMIT` | `0` (off) |  | Community | Requests a second each caller may make per server process: the API key (its previous form counted with it), each Enterprise key, signed-in user and SCIM token, and on a server without authentication (loopback only) every caller as one, `anonymous`. `/v1`, `/mcp` and SCIM are limited; `/health`, `/ready`, `/metrics` and the DSR webhooks (OneTrust and Transcend, authenticated by their own signatures) are not. Over it: 429 with `Retry-After`, counted in `receiptdb_rate_limited_total`, never in the audit log. Per process: with N replicas of W workers a caller may make N x W times it. A request refused here isn't counted against an Enterprise tenant's quotas |
| `RECEIPTDB_RATE_BURST` | twice the rate |  | Community | Requests a caller may spend at once before the rate applies |
| `RECEIPTDB_AUTH_FAILURES_PER_MINUTE` | `0` (off) |  | Community | Failed authentications a minute per client address; past them the address gets 429 for any request, the right key included, until it refills (IPv6 by /64). Behind a proxy, set `RECEIPTDB_FORWARDED_ALLOW_IPS` first, or every client shares the proxy's address and one client's failures lock out all; `receipt config check` warns |
| `RECEIPTDB_FORWARDED_ALLOW_IPS` | none (loopback) |  | Community | The proxies whose `X-Forwarded-For` names the client (comma-separated addresses or networks holding the proxy's own addresses and no client's: the server skips trusted addresses from the right, so a client inside the set, or any client under `*` behind a proxy that appends to the header, chooses its address; [ops/security.md](ops/security.md#rate-limits)); `receipt serve --forwarded-allow-ips` overrides it. What the failed-authentication throttle and the access log see as the client |
| `RECEIPTDB_ALLOW_UNAUTHENTICATED` | `off` |  | Community | `1` lets `receipt serve` listen beyond `localhost` with no authentication. Only for a trusted private network |
| `RECEIPTDB_ALLOWED_HOSTS` | `localhost`, `127.0.0.1` and `::1` |  | Community | Comma-separated host names a server with no `RECEIPTDB_API_KEY` and no Enterprise authentication answers for, the `Host` a request names (`*`: any); others get 421, so a web page whose name is re-pointed at this machine can't call it. A server run with `RECEIPTDB_ALLOW_UNAUTHENTICATED` lists the names it is reached by, its probes' too. With authentication, any name is answered |
| `RECEIPTDB_SCIM_TOKEN` | none | yes | Enterprise | Bearer token your identity provider uses for SCIM provisioning at `/scim/v2` |
| `RECEIPTDB_OIDC_ISSUER` | none |  | Enterprise | OIDC issuer URL (Okta, Entra ID, Keycloak, ...) to accept SSO tokens |
| `RECEIPTDB_OIDC_CLIENT_ID` | none |  | Enterprise | OIDC client ID (for the explorer's sign-in and as the default audience) |
| `RECEIPTDB_OIDC_AUDIENCE` | none |  | Enterprise | Accept access tokens for this audience instead of ID tokens |
| `RECEIPTDB_OIDC_MATCH` | `email` |  | Enterprise | How tokens map to directory users: `email` (default; requires `email_verified`), `sub` or `oid` (matched against SCIM `externalId`) |
| `RECEIPTDB_OIDC_ADMIN_GROUPS`, `RECEIPTDB_OIDC_WRITE_GROUPS`, `RECEIPTDB_OIDC_AUDIT_GROUPS` | none |  | Enterprise | Comma-separated directory groups granted those scopes, by display name or as `id:<externalId>` (with an authorization engine, `id:<object id>`). Everyone gets `read`. An `admin` of the default directory is the deployment: it manages every tenant's keys, SCIM tokens and webhooks |
| `RECEIPTDB_OIDC_TENANT_CLAIM` | none |  | Enterprise | Optional: a token claim naming the tenant a user signs in to (`default` for the default schema's directory). It only chooses among the directories that provision the user; when set, a token without it is refused. Unset, a user provisioned in one directory signs in to it, and one in several chooses with the `X-ReceiptDB-Tenant` header ([enterprise/identity.md](enterprise/identity.md#single-sign-on-oidc)) |

## Groups from an authorization engine

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_AUTHZ_ENGINE` | none |  | Enterprise | `spicedb` or `openfga`: users' groups come from that authorization engine instead of the SCIM directory, which still says who the users are. Unset (the default), the directory's groups ([enterprise/identity.md](enterprise/identity.md#groups-from-spicedb-or-openfga)) |
| `RECEIPTDB_AUTHZ_URL` | none |  | Enterprise | The engine's HTTP API: SpiceDB's REST gateway (`spicedb serve --http-enabled`, port 8443 by default), OpenFGA's HTTP endpoint (port 8080) |
| `RECEIPTDB_AUTHZ_TOKEN` | none | yes | Enterprise | The bearer token the engine is called with: SpiceDB's preshared key, an OpenFGA API token. A secret |
| `RECEIPTDB_AUTHZ_STORE`, `RECEIPTDB_AUTHZ_MODEL` | none |  | Enterprise | OpenFGA's store ID (required) and authorization model ID (optional: the store's latest when unset) |
| `RECEIPTDB_AUTHZ_USER_TYPE`, `RECEIPTDB_AUTHZ_USER_ID` | `user`, `user_name` |  | Enterprise | The engine's object type for users (default `user`) and which of the directory's facts is their ID there: `user_name` (default; an email lowercased) or `external_id` (the SCIM `externalId`, the identity provider's ID for the user). A SpiceDB object ID holds only letters, digits and `/_\|-=+`, so neither an email nor a dotted name can be one: a user whose ID the engine can't hold holds no groups (`no_id`) |
| `RECEIPTDB_AUTHZ_GROUP_TYPE`, `RECEIPTDB_AUTHZ_GROUP_RELATION` | `group`, `member` |  | Enterprise | The object type whose objects are the user's groups (default `group`) and the relation or permission the user holds on them (default `member`): SpiceDB's LookupResources, OpenFGA's ListObjects |
| `RECEIPTDB_AUTHZ_CACHE_SECONDS` | `10` |  | Enterprise | How long a process keeps a user's groups (default 10; 0 asks on every request): the bound on how long a removed membership keeps working |
| `RECEIPTDB_AUTHZ_TIMEOUT_SECONDS` | `2` |  | Enterprise | How long a request waits for the engine (default 2) before the user resolves to no groups |
| `RECEIPTDB_AUTHZ_LIST_LIMIT` | `1000` |  | Enterprise | Default 1000, OpenFGA's own `OPENFGA_LIST_USERS_MAX_RESULTS`: a document's readers from the engine at this many users or more keep only their groups, so raise both together ([enterprise/engine-readers.md](enterprise/engine-readers.md)) |
| `RECEIPTDB_AUTHZ_OBJECTS_LIMIT` | `1000` |  | Enterprise | The engine watcher (`receipt-ee authz watch`): an OpenFGA ListObjects answer of this many objects or more (default 1000, OpenFGA's own `OPENFGA_LIST_OBJECTS_MAX_RESULTS`) may be cut short, so a change whose answer is that long owes a reconcile of its document type. Set it to the server's value when you raise that. SpiceDB's answers are never cut ([enterprise/engine-readers.md](enterprise/engine-readers.md)) |

## The model

The model-backed features (`receipt ask` and `--reanswer`, grounding with `RECEIPTDB_GROUNDING=model`, the
model injection scanner) use one configured model, `RECEIPTDB_MODEL`. Memory extraction for `/v1/memory`
has its own setting, `RECEIPTDB_MEMORY_MODEL`, and runs only when it is set: an embedder alone never
calls a model. Nobody needs an Anthropic key unless they choose Claude. What each feature sends where is
listed in [ops/security.md](ops/security.md#what-leaves-your-network).

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_GROUNDING` | `lexical` |  | Community | Check every answer recorded through the API against its sources: `lexical` (offline word and number overlap), `model` (asks a model; `claude` still means the same), or `off` |
| `RECEIPTDB_GROUNDING_MODEL` | the configured model |  | Community | The model grounding checks use, as `provider:model`, when it should differ from `RECEIPTDB_MODEL` |
| `RECEIPTDB_MODEL_TIMEOUT` | `60` |  | Community | Seconds a call to the configured model may take (grounding, memory extraction, `ask`) |
| `RECEIPTDB_MODEL` | `anthropic:claude-opus-5-5` |  | Community | `provider:model` (both images ship the Anthropic SDK; a sentence-transformers embedder needs a custom image with the `live` extra). Providers: `anthropic` (the official SDK; `ANTHROPIC_API_KEY`), `openai` (OpenAI, or any OpenAI-compatible endpoint: Azure OpenAI, vLLM, LiteLLM, ...), `ollama` (a local Ollama; endpoint defaults to `http://127.0.0.1:11434/v1`), `bedrock` (AWS Bedrock through the Converse API, any model, with the usual AWS credentials). `receipt ask --model` overrides it |
| `RECEIPTDB_MODEL_BASE_URL` | OpenAI's |  | Community | The OpenAI-compatible endpoint, e.g. `https://<resource>.openai.azure.com/openai/v1` or `http://vllm:8000/v1` (`OPENAI_BASE_URL` is read too for an `openai:` model); for an `ollama:` model, an Ollama elsewhere than this machine (its destination is then `ollama`, not `local`) |
| `RECEIPTDB_MODEL_API_KEY` | none | yes | Community | Its key (`OPENAI_API_KEY` is read too); local servers usually need none |
| `RECEIPTDB_MODEL_REGION` | `AWS_REGION` |  | Community | The Bedrock region |
| `RECEIPTDB_MEMORY_MODEL` | none |  | Community | The model that extracts memories and decides updates for the `/v1/memory` endpoints, as `provider:model` (the same endpoint, key and region settings apply). Unset, the memory endpoints answer 501 and no model is called; `RECEIPTDB_EMBED_MODEL` is needed too |
| `RECEIPTDB_MEMORY_EMBED_MODEL` | none |  | Community | An embedding model for memories only (the same forms as `RECEIPTDB_EMBED_MODEL`), when they should be embedded differently from documents: their vectors go to that model's side index, outside the documents' search index, and memory search reads it. Unset: memories use `RECEIPTDB_EMBED_MODEL`. |
| `ANTHROPIC_API_KEY` | none | yes | Community | Needed when a configured model is `anthropic:` (the default for `RECEIPTDB_MODEL`): `receipt ask`, model grounding, the model injection scanner, and the memory endpoints when `RECEIPTDB_MEMORY_MODEL` names an Anthropic model |
| `OPENAI_API_KEY` | none | yes | Community | The key of an `openai:` model's endpoint when `RECEIPTDB_MODEL_API_KEY` is unset; an `openai:` embedder's too, after `RECEIPTDB_EMBED_API_KEY` and then `RECEIPTDB_MODEL_API_KEY`. Never an `ollama:` model's or embedder's |
| `OPENAI_BASE_URL` | none |  | Community | An `openai:` model's endpoint when `RECEIPTDB_MODEL_BASE_URL` is unset; an `openai:` embedder's too, after `RECEIPTDB_EMBED_BASE_URL` and then `RECEIPTDB_MODEL_BASE_URL`. Never an `ollama:` model's or embedder's: theirs is Ollama's own, `http://127.0.0.1:11434/v1`, unless a `RECEIPTDB_` setting names another |
| `AWS_REGION` | none |  | Community | The Bedrock region when `RECEIPTDB_MODEL_REGION` is unset, the AWS KMS master key's region (Enterprise), and the `s3` connector's (default `us-east-1`) |

Content sent to a model is filtered by its egress labels. The destination is `anthropic`, `openai` or `aws`; `local`
for an endpoint whose host is this machine's loopback (`localhost`, `127.0.0.1`, `::1`), an `ollama:` model's by
default; and `ollama` for an `ollama:` model elsewhere. An `ollama:` model or embedder never takes `OPENAI_BASE_URL` or
`OPENAI_API_KEY`, which belong to OpenAI's tools. `receipt ask` retrieves only passages the model may be sent. A
grounding model (`RECEIPTDB_GROUNDING=model`) is sent nothing when the answer's or a passage's labels don't allow it: the
answer is checked in the process (`lexical@1`) and the verdict's `withheld` names the destination and those records.
The memory model is shown only memories it may be sent, and a `/v1/memory/add` whose labels don't allow it, or the
embedder, is refused (400, `EgressError`) before either is called. An embedder that calls an endpoint has a
destination too (`openai`, `ollama`, or `local` on this machine): a record whose labels don't allow it is never sent
to it, and `receipt ingest` with such labels and embedder stops before reading a file; one in the process
(sentence-transformers, `hash`) sends nothing. The scanners have destinations too: `lakera`, an `http`
service's `RECEIPTDB_SCAN_HTTP_DESTINATION` (`scanner`), `pii`'s `RECEIPTDB_PII_DESTINATION` (`presidio`) for the
analyzer service, and `local` for `heuristics`, `prompt-guard` and `pii` in the process
([guides/content-safety.md](guides/content-safety.md#scanning-new-sources)).

## Embeddings and the search index

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_AUTO_INDEX` | `on` |  | Community | The server builds the search index (HNSW) by itself, in the background, once a ledger has 5,000 vectors and no index (checked at startup and after searches; every tenant's ledger). Every ReceiptDB build (these, `POST /v1/ann-index`, `receipt index build` and so the Helm job, `receipt index prune`'s rebuild, a model cutover's) runs one at a time in the database, whatever the workers and replicas, each with the memory its graph needs, up to the larger of `RECEIPTDB_INDEX_BUILD_MEMORY_MB` and the server's `maintenance_work_mem`. A ledger whose build failed waits a minute before the next try, doubling to about an hour (`/v1/status` shows the failure and the next try). `off` if you choose when builds run (`receipt index build`, the Helm job): the server then only warns (see [ops/scaling.md](ops/scaling.md#the-search-index)) |
| `RECEIPTDB_ANN_PIPELINE` | `off` |  | Community | `on` sends an indexed search's settings and its statement to the database together, in one round trip, on a connection with no transaction open (session pooling, direct connections), instead of a transaction block of their own (four round trips). It paid where a server has cores to spare (four processes and more in the server A/B, measured together with the pool's idle check; pinned at four, +20% for both); with one or two processes on few cores it costs up to a quarter, because each search gives up Python's lock more often. Leave it off behind a pooler or proxy that mishandles pipelined statements. Behind `RECEIPTDB_POOLER=transaction` the API's searches always send them together (no transaction is open there), and anything searching inside a transaction uses the block. `RECEIPTDB_SEARCH_FEWER_MESSAGES` (on by default) takes the pipeline whatever this says, so this setting matters only with that one `off`: then `on` here pipelines the search's settings alone, without the cached settings |
| `RECEIPTDB_SEARCH_FEWER_MESSAGES` | `on` |  | Community | `on` (the default) cuts the statements an indexed search sends from five to two, in one round trip: each API process keeps a search's settings (the active model, the index's dimension and breadth, its size estimate, whether vectors are sealed) for up to a second per schema and model, and the search's transaction-local settings travel with its statement in one pipeline whatever `RECEIPTDB_ANN_PIPELINE` says. Set it `off` behind a pooler or proxy that mishandles pipelined statements. With both search switches on, the server benchmarks of 2026-11-05 served 21 to 27% more searches a second at 1, 2, 4 and 8 processes on 8 vCPUs and about 40% more at 32 processes on 32 (docs/benchmarks.md). Behind `RECEIPTDB_POOLER=transaction` the API's searches send the settings and the statement together whether this is on or off; on, they also keep the search's settings, so an indexed search is one round trip there too. A change another process makes (a seal, a cutover, an index built or dropped, `receipt index build --rebuild --ef-search`, an ANALYZE) reaches this process's searches within a second; this process's own as soon as it commits, and within the same second behind `RECEIPTDB_POOLER=transaction`, where it commits with the request. A sealed ledger's readiness after a crash or restore is still read on every search (three statements in two round trips there). Results and access checks are the same either way; what a second of staleness can do (fewer hits or a refusal, never wider access) is in docs/ops/scaling.md. Read once, at start |
| `RECEIPTDB_POOLER_PREPARED` | `off` |  | Community | `on` keeps psycopg's prepared statements behind `RECEIPTDB_POOLER=transaction`, so an indexed search is prepared and `RECEIPTDB_SEARCH_GENERIC_PLAN` applies there: planned once per database backend and schema (Postgres plans again when a search runs under another tenant's schema than the last). Only that statement is prepared; writes and every other statement are sent as they are with it off. Only with a pooler that tracks protocol-level prepared statements in transaction mode: PgBouncer 1.22 or later with `max_prepared_statements` above 0 (our compose files and CI set 200). Never on without one: each connection's statement names are unique, so a pooler that loses one fails it (26000, or 42P05 for a duplicate name), and then the process turns prepared statements off and logs it once; a search is sent again unprepared, and any other request that hit it fails, once per connection at most. Off by default: PgBouncer before 1.22 doesn't track them through a rollback, and RDS Proxy pins the session on one. Read once, at start |
| `RECEIPTDB_SEARCH_IMPLICIT` | `on` |  | Community | `off` makes the search routes behind `RECEIPTDB_POOLER=transaction` run in a transaction of their own, as every other route does, instead of each statement carrying the request's settings in an implicit transaction: the way back for a pooler or proxy that mishandles pipelined statements, since on there every statement of a search is sent in a pipeline with its settings. PgBouncer 1.24.1 in transaction mode is tested (the server warns at start about an older one it can read); older versions, RDS Proxy and other poolers are not yet. Read once, at start. On, a warm indexed search is one round trip with `RECEIPTDB_SEARCH_FEWER_MESSAGES` on, two with it off; off, five and nine. Elsewhere it changes nothing |
| `RECEIPTDB_SEARCH_GENERIC_PLAN` | `on` |  | Community | `on` (the default) runs an indexed search's statement prepared under one generic plan (`plan_cache_mode = force_generic_plan`, set transaction-locally with the search's other settings, so no other statement sees it) instead of planning it again on every execution, which was a large share of the database CPU a search cost. The search's `k`, rounded up to 5, 10, 20, 50, 100, 200, 400 or 800 (an outer `LIMIT k` on the server cuts the rows to `k`, so no more cross the wire), goes into the statement's text, so the plan is costed for about `k` rows (a parameter is costed as a tenth of the table, and that is why Postgres kept planning afresh): at most eight prepared statements per filter shape and connection (past 800, a power of two), each generic plan held in the database backend's memory, so up to eight plans per shape per connection (sizing: docs/ops/scaling.md). psycopg keeps 100 prepared statements per connection and evicts the least recently used, so a workload with more filter shapes than about a dozen prepares some searches again (a statement more, no saving for them). The plan keeps the HNSW index for every caller who takes it (reading everything or a share, with trust, licence, `as_of`, kind and `meta` filters, in each tenant's schema); a caller who reads few embeddings searches exactly as before. The trade-off: the plan never sees a query's values, so a value that would change the best plan doesn't; in ReceiptDB's tests no shape's plan changed, and tenants alternating on one connection are planned again at each change of schema (no saving there). It needs a prepared search: `RECEIPTDB_SEARCH_FEWER_MESSAGES=on` (the default; or `RECEIPTDB_ANN_PIPELINE=on`) on a direct or session-pooled connection, or behind `RECEIPTDB_POOLER=transaction` with `RECEIPTDB_POOLER_PREPARED=on`. Inside a transaction, and behind `RECEIPTDB_POOLER=transaction` without it (which prepares nothing), it sends nothing, and the server warns at start when it was set `on` explicitly. Results are the same either way. Read once, at start |
| `RECEIPTDB_SEARCH_MEMOIZE` | `off` |  | Community | `off` (the default) plans an indexed search without a Memoize node (`enable_memoize = off`, set transaction-locally with the search's other settings, so no other statement sees it): the passage of each hit is read through its primary key in a nested loop instead. A cache in front of that lookup can never hit, since each passage appears once in a result, and on a large corpus the planner sizes it for the rows it expects before the search's limit. `on` lets the planner choose Memoize again, the behaviour before 1.0.0-rc.2. Results are the same either way. Read once, at start |
| `RECEIPTDB_SEARCH_SELECTIVE_SHARE` | `0.002` |  | Community | The share of a model's vectors under which a caller's search runs filter-first (the readable embeddings first, then exact distances for those) instead of through the search index: a caller who can read fewer than 5,000 embeddings, or fewer than this share of the model's vectors where that is more (0.002, 0.2%), up to `RECEIPTDB_SEARCH_SELECTIVE_MAX`, is searched exactly and gets the true nearest k; a filtered index scan finds fewer of them the less a caller reads. Higher sends more callers filter-first, whose cost grows with what they can read. `0` keeps the fixed 5,000. The vector count is the index's own estimate ([ops/scaling.md](ops/scaling.md#the-search-index)). Read once, at start |
| `RECEIPTDB_SEARCH_SELECTIVE_MAX` | `20000` |  | Community | The most readable embeddings a caller may have and still be searched filter-first, whatever `RECEIPTDB_SEARCH_SELECTIVE_SHARE` gives: filter-first is exact, and its cost grows with every embedding the caller can read, so this bounds its slowest search. Under it the choice is recall first; over it the search index serves the caller. Never below 5,000. Read once, at start |
| `RECEIPTDB_INDEX_BUILD_MEMORY_MB` | `2048` |  | Community | The most memory (`maintenance_work_mem`) a search-index build may take. Every build path (`receipt index build`, the Helm job, `RECEIPTDB_AUTO_INDEX`, `POST /v1/ann-index`, a model cutover) gives the build what its HNSW graph needs, up to this or the server's own setting, whichever is larger, and never more than the graph needs: in memory a build is several times faster (a 1M-vector build took 20.5 min on stock Postgres's 64 MB, 6.1 min with this setting on default Postgres: [benchmarks.md](benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)). A build that won't fit is said before it starts and recorded (`ann_index.build` in `/v1/status`). A build short of shared memory (a container's `/dev/shm`) is retried without parallel workers, and recorded too. `0` leaves the server's setting. Set it below the database server's free memory (`receipt index build --dry-run` shows what a build needs) |
| `RECEIPTDB_INDEX_PRUNE_SHARE` | `0.1` |  | Community | `receipt index prune` (and `Ledger.prune_index`) rebuilds a model's search index once retracted and superseded embeddings are at least this share of its entries, leaving them out; below it, it does nothing. `0` prunes whenever there's one ([ops/scaling.md](ops/scaling.md#the-search-index)). |
| `RECEIPTDB_SEARCH_RETIRE_INTERVAL` | `300` |  | Community | Seconds: the server takes retracted, superseded, stale and held passages out of the full-text index search reads, and the vectors of such embeddings out of an exact search when their model has no index, in the background, a few seconds after a status change and at most once in this many seconds a ledger, one ledger at a time a process (`Ledger.retire_for_search`; nothing is built). `0` turns it off: then only `receipt index prune` does it ([ops/scaling.md](ops/scaling.md#the-search-index)). It runs on a direct connection of its own (RECEIPTDB_DIRECT_DSN), one a process at most |
| `RECEIPTDB_SEARCH_RETIRE_MAX_ROWS` | `100000` |  | Community | The most passages and vectors one background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) or `receipt index prune` takes out of what search reads; the rest go to the next run, which comes after a short backoff. Each is about 4 KB of WAL with its vector, so this bounds a run's WAL (about 400 MB at the default); `0`: no bound |
| `RECEIPTDB_SEARCH_RETIRE_PAUSE` | `0.05` |  | Community | Seconds the background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) and `receipt index prune` pause after each batch of 5,000 records they mark, so the WAL and the I/O come paced; `0`: no pause |
| `RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL` | `86400` |  | Community | Seconds: how often the server's background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) walks every live passage of a ledger instead of only the status changes since the last run, a safety net; timed by the ledger, from its first run. `0`: never (`receipt index prune --full` still does) |
| `RECEIPTDB_EMBED_MODEL` | none for the server (`BAAI/bge-small-en-v1.5` for the CLI) |  | Community | The embedder for the `/mcp` endpoint's searches and the server-side `/v1/memory` endpoints (which also need `RECEIPTDB_MEMORY_MODEL`), and the default for `receipt ingest/search/ask`: a sentence-transformers model name (needs `receiptdb[live]`; its weights are downloaded from Hugging Face once, and the log says so before it happens), or `openai:<model>` / `ollama:<model>` for an OpenAI-compatible embeddings endpoint, which the API image can use without local weights |
| `RECEIPTDB_EMBED_BASE_URL`, `RECEIPTDB_EMBED_API_KEY` | the model endpoint's (above) | `RECEIPTDB_EMBED_API_KEY` | Community | The embeddings endpoint and key for an `openai:` or `ollama:` embedder |

## Importing

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_IMPORT_API_KEY` | none | yes | Community | `receipt import qdrant`, `weaviate`, `pinecone`, `elasticsearch`, `opensearch` or `chroma`: the store's API key (Qdrant's `api-key` header, Weaviate's bearer token, Pinecone's `Api-Key`, Elasticsearch's encoded API key sent as `ApiKey`, OpenSearch's `user:password` sent as basic authentication, Chroma's token sent as `x-chroma-token` and as a bearer token), kept out of the command line ([guides/importing.md](guides/importing.md#importing-from-another-vector-store)) |
| `RECEIPTDB_IMPORT_DSN` | none | yes | Community | `receipt import pgvector`: the database holding the table to import, a libpq connection string |

## Scanning new sources

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_SCAN` | `off` |  | Community | The scanners that screen each new source, comma-separated, run in this order until one flags it: `heuristics` (regular expressions, offline), `model` (asks `RECEIPTDB_MODEL`), `prompt-guard` (Meta's Prompt Guard 2 in the process; needs `receiptdb[promptguard]`), `lakera` (Lakera Guard), `http` (your own service) and `pii` (personal-data detection with Presidio or built-in patterns: it labels a source `pii` and proposes data subjects, never holds it; put it first, [guides/content-safety.md](guides/content-safety.md#personal-data-detection)). A flagged source is quarantined with its derivatives until reviewed, and the verdicts are kept on it (`GET /v1/records/{id}/verdicts`). A source whose egress labels don't allow a scanner's destination is not sent to it ([guides/content-safety.md](guides/content-safety.md#scanning-new-sources)) |
| `RECEIPTDB_SCAN_ON_ERROR` | `quarantine` |  | Community | What a defence (every scanner but the personal-data detector) that can't decide (unreachable, timed out, an answer that doesn't parse) does to the source: `quarantine` holds it for review, `allow` lets it in and goes on to the next scanner. The detector's failures are `RECEIPTDB_PII_ON_ERROR`'s |
| `RECEIPTDB_SCAN_TIMEOUT` | `10` |  | Community | Seconds one request to `lakera` or `http` may take before it counts as an error; after three errors in a row a scanner isn't asked for 60 s ([guides/content-safety.md](guides/content-safety.md#scanning-new-sources)) |
| `RECEIPTDB_SCAN_CONCURRENCY` | `8` |  | Community | How many of the batches' new sources (`POST /v1/sources/batch`, an import, a connector's sync) the process screens at once, across every batch it writes at the same time; 1 screens one at a time. A write of one source isn't counted. A scanner of your own must be safe to call from several threads, or run at 1 ([guides/content-safety.md](guides/content-safety.md#scanning-new-sources)) |
| `RECEIPTDB_PROMPT_GUARD_MODEL` | `meta-llama/Llama-Prompt-Guard-2-22M` |  | Community | The classifier `prompt-guard` loads at start: a Hugging Face ID (the weights are gated: accept the Llama licence and set `HF_TOKEN`) or a local directory holding them |
| `RECEIPTDB_PROMPT_GUARD_THRESHOLD` | `0.5` |  | Community | The malicious-class probability, in any 512-token segment, from which `prompt-guard` flags a source |
| `RECEIPTDB_LAKERA_API_KEY` | none | yes | Community | Lakera Guard's API key, needed by `lakera` |
| `RECEIPTDB_LAKERA_URL` | `https://api.lakera.ai` |  | Community | Lakera Guard's endpoint; a regional one such as `https://eu.api.lakera.ai` |
| `RECEIPTDB_LAKERA_PROJECT_ID` | none |  | Community | The Lakera project whose policy decides what is flagged (the account's default policy otherwise) |
| `RECEIPTDB_SCAN_HTTP_URL` | none |  | Community | Your scanner's endpoint for `http`: it receives `{"text": ...}` and answers `{"flagged": true\|false}`, optionally with `reason`, `score` and `categories` ([guides/content-safety.md](guides/content-safety.md#your-own-scanner-over-http)) |
| `RECEIPTDB_SCAN_HTTP_TOKEN` | none | yes | Community | Sent to it as `Authorization: Bearer <token>` |
| `RECEIPTDB_SCAN_HTTP_DESTINATION` | `scanner` |  | Community | Its destination name for egress labels; set `local` only if the service runs inside the boundary that `local` means to you |

## Personal-data detection

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_PII_ENGINE` | `presidio` |  | Community | `pii`'s analysis: `presidio` (Microsoft Presidio, in the process or its service: identifiers, and names with a spaCy model) or `patterns` (built in: email addresses, phone numbers, card numbers, IBANs and the national identifiers you add, by pattern and checksum, in the process with no extra and no model; no names or postal addresses). With `patterns`, `RECEIPTDB_PII_URL`, `_MODEL`, `_DESTINATION` and `_LANGUAGE` have no effect ([guides/content-safety.md](guides/content-safety.md#personal-data-detection)) |
| `RECEIPTDB_PII_URL` | none |  | Community | `pii`: Presidio's analyzer service (`http://presidio-analyzer:3000`). Unset, Presidio runs in the process (`pip install 'receiptdb[pii]'` and a spaCy model). Asked at start: one that doesn't answer is a warning, not a refusal (the detector starts with its breaker open and asks again within a minute); `receipt config check` refuses it |
| `RECEIPTDB_PII_DESTINATION` | `presidio` |  | Community | The service's destination name for egress labels (in the process it is `local`): a source labelled `egress: [local]` isn't sent to it, and is let in as declared |
| `RECEIPTDB_PII_MODEL` | `en_core_web_lg` |  | Community | The spaCy model Presidio loads in the process (`python -m spacy download en_core_web_lg`) |
| `RECEIPTDB_PII_LANGUAGE` | `en` |  | Community | The language text is analysed as: one per deployment. Text in another language is analysed as this one: identifiers are still found, names mostly not, and some words are taken for names ([compliance/erasure.md](compliance/erasure.md#personal-data-the-detector-doesnt-find)) |
| `RECEIPTDB_PII_ENTITIES` | `EMAIL_ADDRESS,PHONE_NUMBER,CREDIT_CARD,IBAN_CODE,PERSON` |  | Community | The entity types looked for, comma-separated, among the engine's recognisers (an unknown one stops the start). Presidio's: `PERSON`, `US_SSN`, `UK_NHS`, `IP_ADDRESS`...; remove `PERSON` to look for identifiers only. Unset under `patterns`, its four: `EMAIL_ADDRESS`, `PHONE_NUMBER`, `CREDIT_CARD`, `IBAN_CODE`. Under either engine `US_SSN`, `US_ITIN`, `UK_NHS` and `UK_NINO` are opt-in: add the national identifiers of the countries your records come from |
| `RECEIPTDB_PII_THRESHOLD` | `0.5` |  | Community | The score a finding needs to count, from 0 to 1 |
| `RECEIPTDB_PII_THRESHOLDS` | `PHONE_NUMBER=0.4` |  | Community | Per entity type, above the default: `PERSON=0.9,PHONE_NUMBER=0.4`. Setting it replaces the whole default, so keep `PHONE_NUMBER=0.4` in it unless you mean to change it. Calibrated on the fixture corpus with Presidio: a phone number with no context word scores 0.4, with one ("phone", "call") 0.75; a name scores 0.85 whatever it names, so a threshold can't tell a person from a product called like one (the allow list does). Under `patterns` the same, but a phone number written without `+` and with no context word scores 0.3 and doesn't count |
| `RECEIPTDB_PII_ALLOW_FILE` | none |  | Community | Terms never counted, one a line, matched exactly and case-folded, or `@domain` for every address at a domain: your role addresses, product names, the people who run the deployment. Read at start and again when the file changes (`receipt pii scan --rescan` clears what it raised before) |
| `RECEIPTDB_PII_DENY_FILE` | none |  | Community | Terms always counted, one a line as `ENTITY_TYPE: term` or `ENTITY_TYPE: /regex/` (your customer-ID format, say). Read at start and again when the file changes |
| `RECEIPTDB_PII_PROMOTE` | none |  | Community | `EMAIL_ADDRESS`: every email address found is a data subject of the source at once (sealed under it in Enterprise), not a proposal a person promotes. The one value accepted |
| `RECEIPTDB_PII_PROMOTE_MAX` | `20` |  | Community | With `RECEIPTDB_PII_PROMOTE`: a source with more addresses than this gets none promoted (a directory or a mailing-list archive, not a document about each of them); they stay proposals |
| `RECEIPTDB_PII_EXEMPT` | none |  | Community | URI prefixes the detector skips, comma-separated (its verdict says `skipped`) |
| `RECEIPTDB_PII_ON_ERROR` | `quarantine` |  | Community | What a source does when the detector can't analyse it (the analyzer unreachable, timed out, its breaker open). The scanners after it run and decide either way. `quarantine`: held for review when none of them flagged it, released by `receipt release --outcome error` or analysed at its next write; `allow`: let in as declared with the detector's `error` kept, counted as `unanalysed` in the writer's report, and analysed later by `receipt pii scan` |

## Erasure and its keys

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_SUBJECT_SECRET` | none | yes | Community | The secret for the keyed hashes erasure keeps of subjects, URIs, content and reasons (tombstones, events, the status history, holds). Without it those are plain SHA-256 digests, which anyone with the database can confirm a guess against; the server warns at startup. Keep it outside the database, like any secret; the first start after setting it converts existing hashes (`receipt hashes`). ReceiptDB Enterprise with crypto-shredding derives the secret from the master key and ignores this ([limitations.md](limitations.md), [enterprise/crypto-shredding.md](enterprise/crypto-shredding.md#keyed-hashes)) |
| `RECEIPTDB_SUBJECT_SECRET_PREVIOUS` | none | yes | Community | After a rotation: the earlier secrets, comma-separated, oldest first. Stored hashes get a layer per secret and are brought to the current one by the next start or `receipt hashes upgrade`; every earlier secret stays needed for lookups, so rotate rarely |
| `RECEIPTDB_CERTIFICATE_DIR` | `.` |  | Community | Where `receipt erase` writes each erasure's certificate when `--certificate` isn't given (`erasure-<its ID>.json`, readable by its owner only; the current directory by default; `off` writes none). Where the file can't be written (the container image's working directory, a read-only file system), the command prints the certificate instead: point this at a mounted volume there. After a restore the certificates are what replays the erasures since the backup, and the database can't issue one again: archive them outside the database ([ops/backup-restore.md](ops/backup-restore.md#keeping-the-certificates)) |
| `RECEIPTDB_REASON_CHECK` | `on` |  | Community | Refuse a reason (for a retraction, quarantine, relabel, erasure, retention or hold, and an approval's or a release's note) that contains an email address or a `person:` / `user:` identifier, since reasons are kept in the audit log ([compliance/erasure.md](compliance/erasure.md#what-the-log-and-certificates-may-contain)). `off` for deployments whose ordinary identifiers look like these |
| `RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT` | none | yes | Enterprise | Crypto-shredding master key: base64 of a data key encrypted by AWS KMS, decrypted at startup with `kms:Decrypt` (envelope encryption; `aws kms generate-data-key`). The plaintext never leaves process memory |
| `RECEIPTDB_MASTER_KEY_KMS_KEY_ID` | none |  | Enterprise | Optional: pins the KMS key the ciphertext must come from |
| `RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT`, `RECEIPTDB_MASTER_KEY_GCP_KMS_KEY` | none | `RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT` | Enterprise | The same with Google Cloud KMS: the ciphertext (`gcloud kms encrypt`) and the key's resource name |
| `RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT`, `RECEIPTDB_MASTER_KEY_AZURE_KEY_ID`, `RECEIPTDB_MASTER_KEY_AZURE_ALGORITHM` | none, none, `RSA-OAEP-256` | `RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT` | Enterprise | The same with an Azure Key Vault key: the wrapped key, the key's ID, and the wrapping algorithm (`RSA-OAEP-256` by default) |
| `RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT`, `RECEIPTDB_MASTER_KEY_VAULT_KEY` | none | `RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT` | Enterprise | The same with HashiCorp Vault's Transit engine: the ciphertext in Transit's own form, `vault:v<n>:…` (`vault write -f transit/datakey/wrapped/<key> bits=256`), and the Transit key's name. Needs `VAULT_ADDR` and an authentication method, below ([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault)) |
| `RECEIPTDB_MASTER_KEY` | none | yes | Enterprise | The master key itself, base64 of 32 bytes: from a mounted file as `RECEIPTDB_MASTER_KEY_FILE`, or inline (development only). The sources are tried in this table's order, and the first one set is used; one that fails stops the start |
| `RECEIPTDB_MASTER_KEY_STARTUP_SECONDS` | `30` |  | Enterprise | Default 30: how long a start waits for the master key from AWS KMS, Google Cloud KMS, Azure Key Vault or Vault ([enterprise/crypto-shredding.md](enterprise/crypto-shredding.md)) |
| `RECEIPTDB_SEAL_VECTORS` | `off` |  | Enterprise | `on`: vectors about data subjects are kept durably only sealed, and the searchable copy is unlogged, rebuilt after a crash, failover or restore (see [enterprise/crypto-shredding.md](enterprise/crypto-shredding.md)). One-way. Default off |
| `RECEIPTDB_KEYSTORE_DSN` | none | yes | Enterprise | A separate PostgreSQL instance for crypto-shredding's subject keys (not just another database on the ledger's instance), so the ledger's backups hold no keys (recommended; see [ops/backup-restore.md](ops/backup-restore.md#backups-and-erasure)) |

## HashiCorp Vault

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_VAULT_TRANSIT_MOUNT` | `transit` |  | Enterprise | Where Transit is mounted (default `transit`) |
| `RECEIPTDB_VAULT_AUTH` | `token` |  | Enterprise | How the Transit call authenticates (default `token`): `agent` (no credential: `VAULT_ADDR` is Vault Agent's listener, which adds its own token; the pod holds no Vault credential), `kubernetes` (logs in with the pod's service account), `approle`, or `token` (`VAULT_TOKEN`, or `VAULT_TOKEN_FILE`, e.g. the Agent's token sink). A login's token is revoked after the one call |
| `RECEIPTDB_VAULT_AUTH_MOUNT` | none |  | Enterprise | Where the login method is mounted (default its name: `auth/kubernetes`, `auth/approle`) |
| `RECEIPTDB_VAULT_ROLE` | none |  | Enterprise | The Vault role `kubernetes` logs in as |
| `RECEIPTDB_VAULT_JWT_FILE` | `/var/run/secrets/kubernetes.io/serviceaccount/token` |  | Enterprise | The service account token `kubernetes` logs in with (default `/var/run/secrets/kubernetes.io/serviceaccount/token`) |
| `RECEIPTDB_VAULT_ROLE_ID`, `RECEIPTDB_VAULT_SECRET_ID` | none | `RECEIPTDB_VAULT_SECRET_ID` | Enterprise | AppRole's role ID and secret ID (a secret: `RECEIPTDB_VAULT_SECRET_ID_FILE`). The secret ID is used at every start, so the role must allow reuse ([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault)) |
| `VAULT_ADDR`, `VAULT_NAMESPACE`, `VAULT_CACERT`, `VAULT_TOKEN` | none | `VAULT_TOKEN` | Enterprise | Vault's own variables, read as Vault's tools read them: the address, the namespace (Vault Enterprise and HCP), a CA bundle for a private CA, the token. TLS is always verified: `VAULT_SKIP_VERIFY` is not read |

## Logs, metrics and tracing

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_LOG_FORMAT` | `text` (`json` in the `receiptdb-ee` image) |  | Community | Log lines as text or JSON; the fields are in [ops/monitoring.md](ops/monitoring.md#logs) |
| `RECEIPTDB_LOG_LEVEL` | `info` (`warning` for CLI commands other than `serve`) |  | Community | `debug`, `info`, `warning` or `error` |
| `RECEIPTDB_METRICS` | `on` |  | Community | `off` removes `GET /metrics` |
| `RECEIPTDB_METRICS_TOKEN` | none | yes | Community | If set, `/metrics` requires `Authorization: Bearer <token>`. When the API is authenticated (an API key, or Enterprise's scoped keys or sign-in) and this isn't set, `/metrics` answers 401: give the scraper this token. Use at least 32 characters; a wrong one counts against `RECEIPTDB_AUTH_FAILURES_PER_MINUTE` as a wrong key does |
| `RECEIPTDB_METRICS_PUBLIC` | `off` |  | Community | `1` serves `/metrics` without a token though the API is authenticated, for a deployment whose network already keeps the endpoint private |
| `RECEIPTDB_METRICS_TENANTS` | `100` |  | Community | How many distinct tenants get their own label in per-tenant metrics; the rest are counted as `other` ([ops/monitoring.md](ops/monitoring.md)) |
| `RECEIPTDB_TRACING` | `off` |  | Community | `on` exports OpenTelemetry spans for requests, database statements and cascades (`pip install 'receiptdb[otel]'`); the exporter is configured by the SDK's own `OTEL_*` variables ([ops/monitoring.md](ops/monitoring.md#tracing)), of which ReceiptDB reads `OTEL_SERVICE_NAME` (default `receiptdb`) and `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf`, or `grpc`) itself |
| `RECEIPTDB_TRACING_STATEMENTS` | `off` |  | Community | `on` puts the SQL text (200 characters) on database spans; off because a few statements carry literals |
| `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_PROTOCOL` | `receiptdb`, `http/protobuf` |  | Community | The OpenTelemetry SDK's own variables that ReceiptDB reads itself when `RECEIPTDB_TRACING` is on: the service name and the exporter's protocol (`http/protobuf`, or `grpc`). The SDK's other `OTEL_*` variables configure the exporter ([ops/monitoring.md](ops/monitoring.md#tracing)) |

## The audit log

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_DENIALS_PER_MINUTE` | `60` |  | Community | Access denials (every 401 and 403) recorded as `access_denied` events, per schema and process per minute; a refusal before the caller is known also by its address and its key's ID: that burst, then one a minute. Past it they are counted (`receiptdb_access_denials_total`) and the next one recorded says how many were not. 0 records none; the metric counts them still ([ops/integrations.md](ops/integrations.md#exporting-the-audit-log-to-a-siem)) |
| `RECEIPTDB_SIEM_SPLUNK_URL` | none |  | Community | Send the audit log of the default schema and every tenant to Splunk's HTTP Event Collector, e.g. `https://splunk:8088` (HEC's path, `/services/collector/event`, is added to a bare host) ([ops/integrations.md](ops/integrations.md#exporting-the-audit-log-to-a-siem)) |
| `RECEIPTDB_SIEM_SPLUNK_TOKEN` | none | yes | Community | Required with a Splunk URL: the HEC token |
| `RECEIPTDB_SIEM_SPLUNK_INDEX` | the token's default |  | Community | The Splunk index to write to |
| `RECEIPTDB_SIEM_SPLUNK_SOURCETYPE` | `receiptdb:audit` |  | Community | The events' sourcetype |
| `RECEIPTDB_SIEM_OTLP_URL` | none |  | Community | Send the audit log as OpenTelemetry logs, OTLP over HTTP in JSON, e.g. `http://otel-collector:4318` (`/v1/logs` is added to a bare host) |
| `RECEIPTDB_SIEM_OTLP_HEADERS` | none | yes | Community | Headers for the OTLP endpoint, `name=value` pairs separated by commas, values percent-encoded (OTEL_EXPORTER_OTLP_HEADERS' form), e.g. `authorization=Bearer%20abc` |
| `RECEIPTDB_SIEM_SYSLOG_URL` | none |  | Community | Send the audit log as RFC 5424 syslog: `tls://host:6514` or `tcp://host:514` (octet counting, RFC 6587), or `udp://host:514` (unacknowledged) |
| `RECEIPTDB_SIEM_SYSLOG_FACILITY` | `13` |  | Community | The syslog facility, 0 to 23 (13 is log audit) |
| `RECEIPTDB_SIEM_OPS` | every operation |  | Community | Comma-separated operations to send to every sink, e.g. `erase,relabel,access_denied` |
| `RECEIPTDB_SIEM_FROM` | `now` |  | Community | `start` also sends what the log held before a sink was first configured (a schema that appears later, a new tenant, is always sent from its start) |
| `RECEIPTDB_SIGNING_KEY` | none |  | Enterprise | Path to the Ed25519 key that signs certificates and audit exports (`receipt-ee keygen`) |
| `RECEIPTDB_CHAIN_INTERVAL` | `1` |  | Enterprise | Seconds between the server's rounds appending new events to the tamper-evident event chain (default 1). An event is tamper-evident once chained; `receiptdb_chain_lag_seconds` reports how far behind the chain is ([enterprise/audit-log.md](enterprise/audit-log.md)) |

## Webhooks

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_WEBHOOK_URL` | none |  | Community | POST the default schema's lifecycle events (retractions, supersessions, erasures, quarantine, relabels, and `feed_fork` after a crash, failover, restore or PostgreSQL restart) here, as Standard Webhooks ([ops/integrations.md](ops/integrations.md#reacting-to-changes-the-change-feed-and-webhooks)). A tenant's endpoint is set with `receipt-ee webhook set` instead ([enterprise/tenants.md](enterprise/tenants.md#webhooks-per-tenant)) |
| `RECEIPTDB_WEBHOOK_SECRET` | none | yes | Community | Required with a webhook URL: the signing secret in Standard Webhooks' form, `whsec_` and base64 (`receipt webhook secret` prints one). Anything else stops the start |
| `RECEIPTDB_WEBHOOK_SECRET_PREVIOUS` | none | yes | Community | During a rotation, the previous secret: it also signs every delivery while it is set, so the receiver can move to the new one; remove it once it has |
| `RECEIPTDB_WEBHOOK_OPS` | every lifecycle operation, and `feed_fork` |  | Community | Comma-separated operations to send, e.g. `retract,supersede_parts,erase`. The default also sends `feed_fork`, the change feed forking after a crash, failover, restore or PostgreSQL restart ([ops/integrations.md](ops/integrations.md#reacting-to-changes-the-change-feed-and-webhooks)); a list that leaves it out drops that notice |
| `RECEIPTDB_WEBHOOK_FROM` | `now` |  | Community | `start` also sends events from before the webhook was configured |
| `RECEIPTDB_WEBHOOK_WORKERS` | `4` |  | Community | Threads delivering webhooks for the default schema's endpoint and every tenant's, each with a direct connection of its own, opened when it first has work |
| `RECEIPTDB_WEBHOOK_MAX_ATTEMPTS` | `5` |  | Community | How many times a receiver may refuse one event as content (a 4xx other than 401, 403, 404, 408, 410 and 429), while accepting others, before the event is dead-lettered |

## Answers in Langfuse and Phoenix

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_LANGFUSE_URL` | none |  | Community | Send the default schema's answers to a self-hosted Langfuse as OpenTelemetry spans, e.g. `http://langfuse:3000` (needs `receiptdb[otel]`) ([ops/integrations.md](ops/integrations.md#answers-in-langfuse-and-phoenix)) |
| `RECEIPTDB_LANGFUSE_PUBLIC_KEY` | none |  | Community | Required with a Langfuse URL: the project's public key (`pk-lf-…`) |
| `RECEIPTDB_LANGFUSE_SECRET_KEY` | none | yes | Community | Required with a Langfuse URL: the project's secret key (`sk-lf-…`) |
| `RECEIPTDB_PHOENIX_URL` | none |  | Community | Send the default schema's answers to Arize Phoenix as OpenTelemetry spans, e.g. `http://phoenix:6006` (needs `receiptdb[otel]`) |
| `RECEIPTDB_PHOENIX_API_KEY` | none | yes | Community | A Phoenix API key, when its authentication is on |
| `RECEIPTDB_PHOENIX_PROJECT` | `receiptdb` |  | Community | The Phoenix project the spans go to |
| `RECEIPTDB_ANSWER_SPANS_CONTENT` | `unrestricted` |  | Community | What the spans say of an answer beside its IDs: `unrestricted` sends the question, the answer and the asker of an active answer anyone may read whose egress labels allow the tool (`langfuse`, `phoenix`); `all` drops the readers condition; `off` sends no text, only the IDs and the receipt's own facts (transform, destination, grounding verdict) |
| `RECEIPTDB_ANSWER_SPANS_ERASE` | `on` |  | Community | Delete an erased answer's trace in each tool |
| `RECEIPTDB_ANSWER_SPANS_FROM` | `now` |  | Community | `start` also sends the answers recorded before a tool was first configured |

## Lineage in a data catalog

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_OPENLINEAGE_URL` | none |  | Community | Send the default schema's log to a data catalog as OpenLineage runs: a base URL (`http://marquez:5000` gets `/api/v1/lineage`) or the endpoint itself (DataHub's `/openapi/openlineage/api/v1/lineage`) ([ops/integrations.md](ops/integrations.md#lineage-in-a-data-catalog-openlineage)) |
| `RECEIPTDB_OPENLINEAGE_API_KEY` | none | yes | Community | Sent as a bearer token (a DataHub access token) |
| `RECEIPTDB_OPENLINEAGE_NAMESPACE` | `receiptdb://<database host>:<port>` |  | Community | The jobs' and datasets' namespace in the catalog; set it where the database host may change (a new host is a new namespace, so new datasets and runs) |
| `RECEIPTDB_OPENLINEAGE_OWNERS` | none |  | Community | Comma-separated owners of the jobs and datasets, e.g. `team:data,user:jdoe` |
| `RECEIPTDB_OPENLINEAGE_FROM` | `now` |  | Community | `start` also sends what the log held before the catalog was first configured |

## Data-subject requests

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_TRANSCEND_SOMBRA_URL` | none |  | Community | Answer Transcend's DSR webhook at `POST /v1/dsr/transcend`: your organisation's Sombra gateway, e.g. `https://multi-tenant.sombra.transcend.io` ([compliance/dsr.md](compliance/dsr.md#data-subject-requests)) |
| `RECEIPTDB_TRANSCEND_API_KEY` | none | yes | Community | Required with a Sombra URL: the data silo's API key, which reports each request's result to Sombra and fetches its signing key |
| `RECEIPTDB_TRANSCEND_SOMBRA_KEY` | none | yes | Community | A self-hosted Sombra's internal key, sent as `x-sombra-authorization` |
| `RECEIPTDB_TRANSCEND_PUBLIC_KEY` | fetched from Sombra |  | Community | Sombra's signing key (PEM), to pin it instead of fetching it from `/public-keys/sombra-general-signing-key` |
| `RECEIPTDB_TRANSCEND_SUBJECT` | `person:{value}` |  | Community | The data-subject identifier for Transcend's core identifier: a template with `{value}` once |
| `RECEIPTDB_TRANSCEND_REQUIRE_TENANT` | `off` |  | Community | With a data silo per tenant: refuse (400) a webhook at the URL without `?tenant=`, which would reach every ledger. The tenant name isn't under Sombra's signature, so a webhook captured from one tenant's silo could otherwise be replayed there ([compliance/dsr.md](compliance/dsr.md#data-subject-requests)) |
| `RECEIPTDB_ONETRUST_URL` | none |  | Community | Poll OneTrust for data-subject requests: your OneTrust host, e.g. `https://app-eu.onetrust.com` ([compliance/dsr.md](compliance/dsr.md#data-subject-requests)) |
| `RECEIPTDB_ONETRUST_CLIENT_ID` | none |  | Community | Required with a OneTrust URL: an OAuth client (client credentials) with the `DSAR_WRITE` and `ATTACHMENT` scopes |
| `RECEIPTDB_ONETRUST_CLIENT_SECRET` | none | yes | Community | That client's secret |
| `RECEIPTDB_ONETRUST_SUBTASK` | `ReceiptDB` |  | Community | The name of the subtask your request workflows add for ReceiptDB; only open subtasks with exactly this name are taken |
| `RECEIPTDB_ONETRUST_ERASURE_TYPES` | none |  | Community | Your OneTrust request types ReceiptDB erases for, comma-separated, compared without case (e.g. `Delete My Data`); this or the access types is required |
| `RECEIPTDB_ONETRUST_ACCESS_TYPES` | none |  | Community | Your OneTrust request types ReceiptDB exports the subject's records for, comma-separated |
| `RECEIPTDB_ONETRUST_SUBJECT` | `person:{value}` |  | Community | The data-subject identifier for the request's email: a template with `{value}` once |
| `RECEIPTDB_ONETRUST_POLL_SECONDS` | `300` |  | Community | How often one replica asks OneTrust for open subtasks (at least 10) |

## MCP server

Over stdio (`receipt mcp`), or over streamable HTTP at `POST /mcp` on the API whenever
`RECEIPTDB_EMBED_MODEL` is set (`RECEIPTDB_MCP=off` removes it). The endpoint is authenticated like `/v1`
(the API key, an Enterprise scoped key or an SSO token) and each tool acts as that caller: a signed-in
user searches as themselves; a key without a fixed identity acts as `RECEIPTDB_MCP_PRINCIPALS`.

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_MCP` | `on` |  | Community | `off` removes the `/mcp` endpoint from the API (it exists whenever `RECEIPTDB_EMBED_MODEL` is set) |
| `RECEIPTDB_MCP_PRINCIPALS` | none |  | Community | Who the agent searches as, e.g. `user:alice@acme.com,group:support`. Fixed by the operator: the model can't widen it |
| `RECEIPTDB_MCP_USER` | `agent` |  | Community | Recorded as the asker of answers (default `agent`) |
| `RECEIPTDB_MCP_ALLOW_ADMIN` | `off` |  | Community | `1` also exposes the `retract_source` tool |
| `RECEIPTDB_MCP_DESTINATION` | none |  | Community | Where the agent's results go, i.e. its model provider (e.g. `anthropic`): only content whose `egress` labels allow it is returned, and answers record it |
| `RECEIPTDB_MCP_MIN_TRUST` | `untrusted` |  | Community | The lowest trust the `search` tool returns (default `untrusted`: everything): `untrusted`, `low`, `medium` or `verified`. The agent's own `min_trust` can raise it, not lower it, and `record_answer` won't cite a passage below it, so an agent that acts on the world can be held to `medium` passages and above |

## Connectors and the live recheck

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_SOURCE_LABELS` | none |  | Enterprise | Path to the label map `receipt-ee sync` reads for Google Drive and SharePoint: what each sensitivity label at the source means in ReceiptDB (readers, egress, `pii`, trust, licence). A document carrying a label the map doesn't name is readable by nobody until it does. Unset, no labels are read ([enterprise/connectors/sensitivity-labels.md](enterprise/connectors/sensitivity-labels.md)). The API server applies its own copy to the live recheck at the source |
| `RECEIPTDB_RECHECK_TIMEOUT` | `2` |  | Enterprise | The live recheck at the source: seconds a request waits for every source it rechecks, and each source request's timeout (default 2). A source unanswered by then drops its records ([enterprise/live-recheck.md](enterprise/live-recheck.md)) |
| `RECEIPTDB_RECHECK_CONCURRENCY` | `32` |  | Enterprise | Default 32: the live recheck's document reads in flight per server process; past it, a request answers 503 with `Retry-After` ([enterprise/live-recheck.md](enterprise/live-recheck.md), "What it costs") |
| `RECEIPTDB_RECHECK_CACHE_SECONDS` | `10` |  | Enterprise | How long a server process keeps a source's answer to a recheck (a document's readers, or that it is gone) for every caller (default 10; 0 asks on every request): with `RECEIPTDB_AUTHZ_CACHE_SECONDS`, the bound on a revocation at the source. No answer is never kept |
| `GOOGLE_ACCESS_TOKEN`, `GRAPH_ACCESS_TOKEN`, `SLACK_BOT_TOKEN`, `CONFLUENCE_URL`, `CONFLUENCE_EMAIL`, `CONFLUENCE_API_TOKEN` | none | `GOOGLE_ACCESS_TOKEN`, `GRAPH_ACCESS_TOKEN`, `SLACK_BOT_TOKEN`, `CONFLUENCE_API_TOKEN` | Enterprise | Credentials for `receipt-ee sync` with the Drive, SharePoint, Slack and Confluence connectors, and, on the API server, for the live recheck at the source of the connector types it rechecks (read-only; one per type; never chosen by a database row). `GOOGLE_ACCESS_TOKEN` is the `gcs` connector's too (`devstorage.read_only`, and `pubsub` with `--events`) |
| `SHAREPOINT_ACCESS_TOKEN` | none | yes | Enterprise | The SharePoint connector's second token, for SharePoint's own audience (`https://<tenant>.sharepoint.com/.default`, the SharePoint API's `Sites.Read.All` or `Sites.Selected`): it reads each site group's members at every pass, so a document granted to a team site's Members is read by them. App-only, it must be minted with a certificate credential (SharePoint refuses a client secret's for its audience). Sync only: the live recheck stays on `GRAPH_ACCESS_TOKEN`. Without it, site groups match nobody and the sync warns once ([enterprise/connectors/sharepoint.md](enterprise/connectors/sharepoint.md#sharepoints-site-groups)) |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | none | yes | Enterprise | The `s3` connector's credentials (`s3:ListBucket` and `s3:GetObject` on the bucket; `sqs:ReceiveMessage` and `sqs:DeleteMessage` on its queue), with `AWS_REGION` (default `us-east-1`); `AWS_SESSION_TOKEN` for temporary ones. All three are secrets, the key ID included (STS and IRSA rotate it with the secret), read at every request, so a pair rotated in their `_FILE`s reaches the next one ([enterprise/connectors/object-storage.md](enterprise/connectors/object-storage.md)) |
| `AZURE_STORAGE_ACCESS_TOKEN`, `AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_KEY` | none | yes | Enterprise | The `azure-blob` connector's credential, exactly one: an Entra token for `https://storage.azure.com/` (Storage Blob Data Reader; Storage Queue Data Message Processor with `--events`), a SAS token, or the account key (Shared Key: every right on the account, the last choice) |

## Development

| Variable | Default | Secret | Edition | Meaning |
|---|---|---|---|---|
| `RECEIPTDB_EE_PUBLIC_KEY` | none |  | Enterprise | Replaces the licence verification key in a development build of Enterprise (one without a production key embedded), so a locally generated licence verifies; a production build ignores it |

The test suites' own variables (the `RECEIPTDB_TEST_` and hunt switches) are described in
the Makefile (the test runner reads them, not the product).
