# Tenants and scoped API keys

For whoever runs one deployment for several customers or teams: tenants as schemas, scoped and bound API keys,
each tenant's webhook and SIEM export, and usage metering and quotas.


```bash
receipt-ee tenant create acme                                   # creates schema t_acme with the ReceiptDB tables
receipt-ee tenant rename acme acme-eu                            # keeps its schema, keys, SCIM tokens, quotas and webhook
receipt-ee tenant disable acme --reason "contract ended"         # refuses its keys, tokens and users; its data stays
receipt-ee tenant remove acme --yes                              # a disabled tenant only: drops its schema for good
receipt index build --all-tenants                               # the search index for every tenant's ledger (ops/scaling.md)
receipt-ee key create --tenant acme --scopes read write --name ingest-service
receipt-ee key create --tenant acme --scopes read --name support-bot
receipt-ee key create --tenant acme --scopes read write --name hr-assistant \
    --principals group:hr --max-trust medium --labels-floor '{"egress": ["local"]}'   # a bound key
receipt-ee key list --tenant acme
receipt-ee key revoke --id <key id>
receipt-ee scim-token create --tenant acme                      # the tenant's own directory (see Identity sync)
receipt-ee scim-token list --tenant acme
receipt-ee scim-token revoke --id <token id>
```

- **Names.** `default` is reserved: it names the default schema's directory (SSO's tenant choice). A
  renamed tenant keeps its schema, keys, SCIM tokens, quotas and webhook endpoint.
- **Ending a tenant.** <a id="ending-a-tenant"></a>Two steps. `receipt-ee tenant disable` (or `POST /v1/tenants/{name}/disable`, or the explorer) refuses the tenant's keys and signed-in users (403, "tenant … is disabled") and its SCIM tokens (401) from their next request (a signed-in user within 5 s), and a DSR platform's request is told the tenant's part isn't done, so it stays open (once the tenant is enabled or removed, OneTrust's next poll finishes it; a Transcend job, answered 400, is restarted in Transcend); its data, keys and settings stay, and `enable` restores it. Nothing new is written into a disabled tenant: its connector watchers skip their passes (one warning) until it is enabled, and its connectors' series leave `/metrics` meanwhile, so the overdue and stuck alerts don't page for a stretch you chose (they return as they were once it is enabled, until a pass succeeds); a one-off `receipt-ee sync` is refused, and a ledger opened with Enterprise (`receipt import --tenant`, `receipt ingest`, scripts) refuses a new record, looking at most every 5 s; holds, erasure, retention and the DSR passes still run there. Two things keep running: its event chain and webhook, which posts its events to the customer's endpoint until `receipt-ee webhook remove --tenant` (the endpoint goes with the tenant at removal), and `receipt-ee authz watch`, which applies the authorization engine's changes to its documents. **Before removing a tenant, delete its `connectors:` and `jobs:` entries** (or stop the processes you run for it): `remove` is refused while one of its connectors' syncs is running, naming the connector; a watcher whose tenant is removed between two passes stops at its next (exit 1, one line) and never connects to the schema again; and a `receipt` command or `receipt-ee sync` pointed at a removed tenant's schema is refused rather than creating it, one created before `RECEIPTDB_TENANT_SCHEMA_PREFIX` changed included (where tenants exist, a command makes only the deployment's schema or a tenant's). `receipt-ee tenant remove --yes` (or `DELETE /v1/tenants/{name}`) then takes a disabled tenant with no active legal hold: in one transaction its keys, SCIM tokens, quotas, usage counters and webhook endpoint go from the control schema and its schema is dropped with everything in it (waiting at most 5 s for its tables, so a request still running there, a background pass that meets the drop in another order, or a hold being placed, makes it give way, nothing removed: try again; the route answers 503 with `Retry-After`), then its schema in a separate key store (`RECEIPTDB_KEYSTORE_DSN`), so the keys its backups' ciphertext needs go too. Export its usage first if you bill on it (`receipt-ee usage --tenant`). Each of the three is an event in the default schema's log (`tenant_disable`, `tenant_enable`, `tenant_remove`, with who and the reason), chained and exported to a SIEM like any other. A DSR request still open when the tenant goes completes without it: nothing of it is left. `tenant create` of an existing tenant's name returns its schema, whatever the prefix is now; with a removed tenant's name it makes a new, empty tenant; it refuses a name whose schema exists with tables no tenant owns (a removed tenant's), naming the schema to look at and drop.
- **A tenant's schema past 63 bytes.** <a id="a-tenants-schema-past-63-bytes"></a>A tenant's schema is `RECEIPTDB_TENANT_SCHEMA_PREFIX` followed by its name, and Postgres cuts a name past 63 bytes without an error, so two tenants whose schemas share their first 63 bytes would be one schema. `tenant create` refuses such a name, naming the bound (with the default prefix `t_` no name reaches it; a prefix of 23 characters or more can). A recorded schema that isn't a lowercase identifier of at most 63 bytes (a row edited by hand, since `tenant create` never records one) is refused by name: the server doesn't start, and `receipt migrate` and `--tenant` say which tenant and what a schema must be. Set the row's `schema` to the one its tables are in, or delete the tenant's rows in `receipt_control` (its keys, SCIM tokens, quotas, usage counters and webhook endpoint, then its `tenants` row).
- **Upgrades.** At every server start, the default schema and every tenant's are brought up to date, core first and whatever the licence includes, then the licensed per-ledger components (directory, event chain, connector state, the key table), so no request ever runs DDL; a tenant is created with the same. Each Enterprise component's DDL is versioned like core's, as `ee.<component>` rows in the schema's `schema_versions` (the control schema's for tenants, keys and usage), so a start against a current schema is one query, and an older ReceiptDB Enterprise refuses a newer schema.
- **Isolation.** Each tenant is a separate Postgres schema, and a key reaches only its own tenant's schema. Isolation is structural, not a filter a query could forget. The same holds for directories: each tenant's users and groups live in its schema.
- **Keys** look like `rdb_<id>_<secret>`. Only a SHA-256 of the secret is stored, the full key is shown once, and `last_used_at` is recorded.
- **Scopes:**

| Scope | Allows |
|---|---|
| `read` | Search, get, explain, expiring, memory search. Records no longer active (retracted, superseded, quarantined) come back as a receipt (ID, kind, status, lineage) without their content |
| `write` | Sources, records, embeddings, answers, memory add and update; memory forget for a signed-in user, of themselves |
| `admin` | Retract, supersede, relabel, erase, quarantine, release, re-derivation, ANN indexes, memory forget with a service key |
| `audit` | Audit export, follow-ups, replay and expired content, and the content of records no longer active |

  Any route not in the scope map requires `admin`, so new endpoints fail closed.
- **Whom a key acts for (the trust model).** A key is either *unbound* or *bound*:
  - An **unbound** key belongs to a trusted backend that authenticates its own users and passes their
    principals with each request (`principals`, or `user` with identity sync). ReceiptDB enforces access
    for the principals it's given. Anyone holding the key can therefore read as anyone, and write any
    trust level: keep unbound keys inside services you control.
  - A **bound** key (`--principals`) reads and writes only as those principals, whatever a request says
    (a group named is stored by its directory ID, like a readers label):
    principals, users and the admin scope's `bypass_acl` in a request are ignored, and it may only build
    on records its principals can read (others are reported as not found). `--max-trust` refuses writes
    above that trust level; `--labels-floor` is applied to everything it writes (sources, records,
    embeddings, answers, memories, relabels, and answers recorded through `/mcp`), so its writes are never
    looser than the floor. A source written without a licence still gets the strictest default.
  - A signed-in user (SSO) always acts as themselves, like a bound key.

  **Bind every key that isn't held by a trusted backend** (an agent, a partner integration, a script on
  a laptop): a stolen bound key reads only what its principals can, and writes only within its limits.
- **Break-glass key.** `RECEIPTDB_API_KEY` still works as a full-access key for the default schema.
- **Which integrations reach tenants.** Every tenant: its own webhook endpoint ([below](#webhooks-per-tenant)), the
  SIEM export ([below](#the-siem-export-across-tenants)), and the DSR platforms, OneTrust and Transcend, whose
  requests reach the default schema and every tenant (or the one tenant a Transcend silo's URL names) and are reported
  done only when done in every one ([compliance/dsr.md](../compliance/dsr.md)). The default schema's only: answer
  spans to Langfuse or Phoenix and the OpenLineage export.
- **Statement statistics.** Each tenant's schema adds its own entries to `pg_stat_statements`, so with enough tenants
  its default `pg_stat_statements.max` (5,000) is outgrown and the extension deallocates entries. Size it as
  [Sizing](../ops/scaling.md#sizing) says; the server's start, `receipt config check` and the tenant creation that
  crosses the estimate warn when it may be too small.

## Webhooks per tenant

Each tenant may have a webhook endpoint of its own: its lifecycle events, and `feed_fork` when its change feed forks
after a crash, failover, restore or PostgreSQL restart, signed with its own secret, as [Standard Webhooks](https://www.standardwebhooks.com) ([ops/integrations.md, "Reacting to changes"](../ops/integrations.md#reacting-to-changes-the-change-feed-and-webhooks)).

```bash
receipt-ee webhook set --tenant acme --url https://hooks.acme.example/receiptdb   # prints the secret, once
receipt-ee webhook show --tenant acme                                             # never the secret
receipt-ee webhook rotate --tenant acme --keep 24      # a new secret, printed once; the old one signs too for 24 h
receipt-ee webhook rotate --tenant acme --finish       # only the new one signs from now
receipt-ee webhook dead-letters --tenant acme [--replay | --discard | --add <event ID>]
receipt-ee webhook remove --tenant acme                # with its position, state and dead letters
```

- **The deployment sets the URL**: the CLI, or `PUT /v1/tenants/{name}/webhook` with the API key or as an admin of
  the default schema's directory (`{"url": …, "ops": […], "from": "now" | "start"}`; without `ops`, every lifecycle
  operation and `feed_fork`), and `DELETE` to remove it. A tenant choosing where the server POSTs would be a request forgery against the deployment's own network, so a
  tenant's admin gets 403 there. A tenant's admin may read its endpoint (`GET`; never its secret, nor credentials the
  URL embeds), rotate its secret
  (`POST /v1/tenants/{name}/webhook/rotate`, `{"keep_hours": 24}` or `{"finish": true}`), and list, replay or discard
  its dead letters (`/v1/webhooks/dead-letters`); another tenant's is 404. Redirects are not followed.
- **The secret** is generated by the server and shown once, by `set` (for a new endpoint) and `rotate`. A new
  endpoint starts at the end of the tenant's feed (`--from start` also sends its past events); a changed URL keeps the
  secret and the position. During a rotation every delivery carries both signatures, so the receiver can move to
  the new secret at any moment of the window (at most 7 days).
- **Delivery** runs on the server's one webhook scheduler and its `RECEIPTDB_WEBHOOK_WORKERS`, for every tenant: a
  tenant's receiver that is down holds one worker for at most its 10 s timeout per attempt and never delays another
  tenant's. The position, the endpoint's state and its dead letters are in the tenant's schema; `GET /v1/status` with
  a tenant's key shows its endpoint. `set` and `remove` answer 503 Busy while a delivery round for the endpoint is in
  flight; retry.
- **The secret at rest** is in the control schema, as the API keys' hashes are: whoever can read it holds the
  deployment, so protect it as the master key's environment.

## The SIEM export across tenants

The deployment's SIEM sinks ([ops/integrations.md](../ops/integrations.md#exporting-the-audit-log-to-a-siem)) carry every tenant's
audit log, each event with its tenant's name, from a position kept in each tenant's schema; a tenant created later is
sent from its first event. A refusal by a tenant's key or user is recorded in that tenant. The sinks are the
deployment's: a tenant's caller sees its backlog in `/v1/status`'s `queues.siem`, never a sink's address, and
`receipt-ee webhook dead-letters --tenant <name> --sink <sink>` handles a tenant's refused events.

## Usage metering and quotas

With `metering` licensed (alongside `rbac`), every request made with a tenant's key is counted per day, in total and per scope. Stored volume is measured from the tenant's schema. This is the basis for usage-based pricing, and quotas stop one tenant from crowding out the others.

```bash
receipt-ee quota set acme --requests-per-day 100000 --max-records 5000000 --max-bytes 20000000000
receipt-ee quota set acme --requests-per-day none         # remove one limit, keep the others
receipt-ee usage --days 30                                 # all tenants; --tenant acme, --json for billing export
curl -H "Authorization: Bearer $ACME_KEY" https://<host>/v1/usage   # a tenant's own usage (read scope)
```

| Quota | Enforced | Over quota |
|---|---|---|
| `requests_per_day` | Exactly, across replicas: the counter is incremented and checked in one statement (after a database failover the day's count can be short: [below](#counts-across-a-failover)) | 429 with `Retry-After` (seconds to midnight, database time); counted as `rejected_requests` |
| `max_records`, `max_vectors`, `max_bytes` | On every write, through the API and from the command line (`receipt import --tenant`, `receipt-ee sync` into a tenant's schema, the MCP server and scripts that attach Enterprise, each keeping its own account, as each server process does): the tenant's schema as last measured (at most 60 s ago), plus what this server process has written since, plus the write itself (a batch counts whole) must stay within the quota. The schema is measured again early, at most once a second, once the process has written a tenth of what the last measurement left. Bytes written since a measurement are estimated from payloads, metadata and vectors; schemas of 100,000 rows or more are counted from PostgreSQL's statistics, which follow commits by about a second. With several replicas, each sees the others' writes only when it measures, so a tenant can overshoot by what the other replicas write between two measurements | 429 naming the quota (a write-scope request already at it is refused before any work); reads, retraction and erasure keep working, so a tenant can always get back under |

- **What counts.** Counters: `requests`, `read_requests`, `write_requests`, `admin_requests`, `audit_requests`, `rejected_requests`. Requests refused for a missing scope (403) are counted too, since they were authenticated. Erased records are tombstones and don't count towards `max_records`.
- **Counts across a database failover.** <a id="counts-across-a-failover"></a>The request counters are committed on the primary without waiting for a synchronous standby (the standby still receives them, as it receives everything, moments later). Every tenant request counts itself before it runs, searches and reads included, so a count that waited for the standby would stop all of a tenant's requests whenever the standby is away; this way they go on being served and counted ([when the synchronous standby goes away](../ops/postgres.md)). The other side of it: a failover keeps the counts the new primary had received, so that day's counters can be short by the requests counted after that: a moment's requests when the standby was streaming, or, if the standby had been away and is promoted before it caught up, the requests served since it left. The counters are only ever short, never over: no request is counted twice, and no tenant is refused or billed for a request it didn't make; a tenant at its `requests_per_day` can make that many more requests that day. Nothing else in the database records each read, so the lost counts aren't rebuilt. For billing, treat a day with a failover on it (the server logs the database's new incarnation and counts it, `receiptdb_database_incarnations_total`) as a lower bound. Stored volume and the storage quotas are measured from the tenant's data and lose nothing. A scoped key's and a SCIM token's `last_used_at` are committed the same way: after a failover one can show the use before last until the next request.
- **Not metered:** the break-glass `RECEIPTDB_API_KEY` and users signed in to the default schema, which are not tenant-scoped. A tenant's signed-in users are metered like its keys.
- **Cost.** One upsert on the tenant's daily counter row per request. That row serialises a single tenant's concurrent requests for the duration of the upsert, with exact counts (every request counted once, whatever the replicas), which sets a ceiling on one tenant's metered requests per second: per tenant, not per server. Tenants needing more would need in-memory batching of the counters (not built). With a storage quota set, each write takes one more round trip (its transaction's ID, so a measurement knows which writes it already includes), and the schema is measured at most once a minute, or once a second after large writes, by one request at a time (the others wait for its measurement).
