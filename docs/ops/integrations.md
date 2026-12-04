# Integrations

For operators connecting ReceiptDB to the rest of their stack: the change feed and webhooks, the audit log in a SIEM,
answers in Langfuse and Phoenix, and lineage in a data catalog through OpenLineage.

## Reacting to changes: the change feed and webhooks

When a source is retracted, superseded or erased, the answers built on it change status. Two ways
for your app to find out:

- **Poll** `GET /v1/events?after=<last id>` (audit scope), or `receipt events --follow`. Each
  lifecycle event includes the IDs of the answers it affected. `GET /v1/followups` lists answers no
  longer valid, with who asked and the current versions of their sources.
- **Webhooks:** set `RECEIPTDB_WEBHOOK_URL` and `RECEIPTDB_WEBHOOK_SECRET` (`receipt webhook secret` prints one),
  and the server POSTs `{"events": [...]}` as they happen. In Enterprise each tenant has an endpoint of its own,
  set by the deployment ([enterprise/tenants.md](../enterprise/tenants.md#webhooks-per-tenant)). Delivery is at least once, in order,
  with retries and a saved position; with several replicas, one sends for an endpoint at a time.
  **After a crash, a failover, a restore or a PostgreSQL restart** the change feed forks, and the poll's default and every webhook without
  an operations filter carry one more event per ledger, `feed_fork`: no answer changed status, and it lists no records.
  Its `detail` holds `lost_from_id` and `floor`, the bounds of the event IDs a restore may have lost, which a receiver that keeps events
  should reconcile ([the change feed after a restore](backup-restore.md#the-change-feed-after-a-restore)); after a
  crash or a planned restart that lost nothing there is nothing to reconcile, and a receiver that acts only on status changes can skip
  the event by its `op`, or leave it out with `RECEIPTDB_WEBHOOK_OPS` (an endpoint's `--ops` in Enterprise).

  Deliveries are [Standard Webhooks](https://www.standardwebhooks.com): the headers `webhook-id` (the same on every
  retry of a batch, after a crash or a failover too), `webhook-timestamp` and `webhook-signature`, and the secret in its `whsec_` form, so a receiver
  verifies with the specification's library in its language, or in Python with ReceiptDB's own:

```python
from standardwebhooks import Webhook          # pip install standardwebhooks
Webhook(SECRET).verify(request.body, request.headers)   # raises if the delivery isn't authentic and recent

from receiptdb.webhooks import verify         # the same check, without the dependency
ok = verify(SECRET, request.body, request.headers)
```

  Event IDs are unique and increasing: use them to ignore the rare duplicate after a crash.

  **Rotating the secret.** While both secrets are valid, `webhook-signature` carries a signature by each (the
  list the specification defines for this), so a receiver configured with either verifies: set
  `RECEIPTDB_WEBHOOK_SECRET` to a new secret and `RECEIPTDB_WEBHOOK_SECRET_PREVIOUS` to the old one, restart, move
  the receiver to the new secret, then remove the previous one. A tenant's is `receipt-ee webhook rotate`.

  **Refusals and dead letters.** A receiver that is down or failing (no answer, a 5xx, 401, 403, 404, 408, 410
  or 429) is retried with backoff to five minutes, forever: the events wait in the feed, and
  `receiptdb_webhook_retry_seconds` says how long. A batch the receiver refuses as content (any other 4xx) is tried
  once more, then halved until the event it refuses is found; once the receiver has accepted another event beside
  it, that event leaves the line: the events after it go on, and it is retried alone, up to
  `RECEIPTDB_WEBHOOK_MAX_ATTEMPTS` (5) times, then kept as a **dead letter**. An event the sender itself can't make a
  request of (a value it can't read or format: Python's own `KeyError`, `TypeError`, `ValueError` and the like) is
  treated the same way, with no HTTP status and the error as its last error, so one event can't stall the export.
  Every other exception (the network's, the HTTP client's, the database's, a key store's) is an outage: retried with
  backoff, nothing dead-lettered. A receiver that
  refuses everything, or a sender that fails on everything, dead-letters nothing. `receipt webhook dead-letters` (or `GET /v1/webhooks/dead-letters`, admin scope) lists
  them, `--replay` sends them again once the receiver is fixed and `--discard` drops them; a refused event with
  nothing after it to show the receiver accepts others waits at the head of the feed, and `--add <event ID>` sets
  it aside by hand. A receiver can therefore see an event after one that preceded it in the feed, but only around
  a refused event. What to do about a receiver that fails or refuses: [webhooks](../runbooks/webhooks.md).

Both carry lifecycle events by default. With every operation (`?ops=all`, `receipt events --all`), writes
appear too: `put_source` and `derive` one per record, and a batch (`derive_many`, batch ingest,
`POST /v1/embeddings`) as one `derive_batch` event whose `detail` has the records it wrote (`records`), how many
of each kind (`kinds`) and its transforms; the records' inputs are in their lineage. A batch of sources
(`put_sources`, `POST /v1/sources/batch`: what `receipt ingest`, `receipt import`, a connector's sync and the
LangChain and LlamaIndex adapters write) is one `put_source_batch` event with the sources it wrote (`records`) and
how many (`count`); their URIs and labels are on the records, not in the event.

## Exporting the audit log to a SIEM

The server can stream the audit log of the default schema and every Enterprise tenant to a SIEM: every event the
log holds (writes, the lifecycle change feed, a tenant's disabling, enabling and removal) and every access denial.
Other administration (keys, SCIM tokens, webhook endpoints, quotas created or changed) is in the server's log only. Configure one or more sinks;
the deployment chooses them, and each tenant's events carry the tenant's name.

| Sink | Settings | What arrives |
|---|---|---|
| Splunk (HTTP Event Collector) | `RECEIPTDB_SIEM_SPLUNK_URL`, `RECEIPTDB_SIEM_SPLUNK_TOKEN`, optional `_INDEX`, `_SOURCETYPE` | One HEC event per log event, sourcetype `receiptdb:audit`, the event's own time |
| OpenTelemetry logs (OTLP over HTTP, JSON) | `RECEIPTDB_SIEM_OTLP_URL`, optional `RECEIPTDB_SIEM_OTLP_HEADERS` | One log record per event: the SIEM event as the body, `receiptdb.*` attributes, `user.name` for a signed-in user (`receiptdb.actor.hash`, their keyed hash, once they are erased as a subject), event name `receiptdb.<op>`, severity WARN for a denial |
| Syslog (RFC 5424) | `RECEIPTDB_SIEM_SYSLOG_URL` (`tls://`, `tcp://` or `udp://`), optional `_FACILITY` | APP-NAME `receiptdb`, MSGID the operation, the SIEM event as JSON for the message; over TCP and TLS framed by octet counting (RFC 6587) |

`RECEIPTDB_SIEM_OPS` narrows what every sink sends (default: every operation). `receipt config check` checks the
combination, and one that doesn't work stops the start.

**The event.** Every sink sends the same object for each event of the log:

```json
{"id": 4182, "time": "2026-10-03T12:04:05.123456+00:00", "tenant": "acme", "op": "retract_ids",
 "category": "lifecycle", "outcome": "success", "actor": {"type": "key", "id": "3f9a1c0b2d4e"},
 "records": ["9c1e…"], "reason": "superseded by the 2026 policy", "detail": {"…": "the event as the log holds it"}}
```

- *who* (`actor`): `{"type": "key", "id": …}` for an Enterprise API key, `{"type": "api_key"}` for the deployment's
  `RECEIPTDB_API_KEY`, `{"type": "user", "name": …}` for a signed-in user (a staff identifier, in plaintext, an email
  lowercased, so a SIEM can correlate it with the identity provider's sign-in logs: [what the log may contain](../compliance/erasure.md#what-the-log-and-certificates-may-contain);
  the event's `detail.by_h` is the name's keyed hash, and once the user is erased as a data subject their events
  carry only it, as `{"type": "user", "hash": …}`),
  `{"type": "scim"}` for the deployment's `RECEIPTDB_SCIM_TOKEN` and `{"type": "scim", "id": …}` for a tenant's SCIM
  token, `{"type": "service", "name": "transcend"}` for Transcend's webhook (authenticated by Sombra's signature,
  [Data-subject requests](../compliance/dsr.md#data-subject-requests)), and `null` for an event written without a caller (the CLI,
  background work);
- *what* (`op`, `category`: `write`, `lifecycle` (the change feed's default operations, `feed_fork` among them),
  `access` or `admin`; `outcome`: `denied` for an access denial or an egress violation);
- *which records* (`records`: the record the event is about and those it lists, at most 1,000, 100 in a syslog
  message; when a batch had more, `record_count` says how many);
- *why* (`reason`, when the operation took one).

`detail` is the event as the log holds it, less the record lists lifted into `records`: subjects and personal URIs
as keyed hashes (with `RECEIPTDB_SUBJECT_SECRET` set; plain digests without it), never content. So a batch of thousands of chunks is one event of bounded size. What a SIEM
receives leaves the system: an erasure later redacts a reason in the log, not in the SIEM's copy, which is one more
reason a reason names no one.

**Access denials.** Every request the server refuses with a 401 or a 403 is an `access_denied` event, as is a signed
Transcend webhook refused at the URL without `?tenant=` (a 400, [data-subject requests](../compliance/dsr.md#data-subject-requests)), with the
status, the method, the route's template (never the raw path), the refusal's text and the request ID; the server's
access log line for that request ID has the client's address, which the event leaves out. A refusal by a known key
or user is recorded in its tenant, by it; one before the caller is known (a bad key, a token that doesn't verify)
in the default schema. A sign-in refused for a provisioned user (deactivated, not in the tenant) is by that user.
At most `RECEIPTDB_DENIALS_PER_MINUTE` (60) are recorded per schema and process each minute, and a refusal before
the caller is known is limited by the client's address as well (the connection's peer, or the client a proxy in
`RECEIPTDB_FORWARDED_ALLOW_IPS` forwards), and by the presented key's ID (`rdb_<id>`) when there is one: each keeps
the same burst, then refills one a minute, and an event takes a token from both. So one stale client (a removed
tenant's, say, calling every second) records its burst and then one event a minute, not one a second, and a client
that changes the key ID on each request from one address records no more. Past a limit a denial is counted in
`receiptdb_access_denials_total`, and the next one recorded for the same address (for a known caller, the same
schema) says how many were not (`suppressed`): every denial is either an event or in exactly one such count. Denials
are in the audit log (`receipt events --all`), not in the change feed or webhooks. The server's log says when
suppression starts in a schema, then at most once a minute how many it counted, and the last count after a quiet
minute or at shutdown.
The per-schema cap is per process, and callers from many addresses can fill it: a flood of bad keys from many
addresses records up to 86,400 events a day in the default schema for each server process (eight replicas: about
690,000), each a row of the permanent log (a chained one with Enterprise) that archiving can't remove for 183 days.
Behind a proxy that isn't trusted to forward the client's address, every caller without a key shares the proxy's.
Lower
`RECEIPTDB_DENIALS_PER_MINUTE` if your log's size matters more than each denial's detail (the metric counts every
one whatever it is), and rate-limit unauthenticated requests in front of the server.

**Delivery.** Each sink delivers like a webhook endpoint: at least once, in the log's order, from a position kept in
each schema (`siem:<sink>`), so a restart or a failover resumes where delivery stopped, and one replica sends for a
sink and a schema at a time. A sink that is down is retried with backoff to five minutes, forever
(`receiptdb_siem_retry_seconds`); an event it refuses as content (a 4xx other than 401, 403, 404, 408, 410 and 429:
HEC's "invalid data format", OTLP's 400) is isolated and dead-lettered as a webhook's is, and
`receipt webhook dead-letters --sink <splunk|otlp|syslog>` (`receipt-ee webhook dead-letters --tenant … --sink …`
for a tenant) lists, replays and discards them. De-duplicate by `id` with `tenant`. A sink first configured starts
at the log's end (`RECEIPTDB_SIEM_FROM=start`: its beginning); a tenant created later is sent from its start, and a
tenant whose schema was still being converted at that moment (an upgrade) starts where the others did; a sink
removed and added again resumes where it stopped. Syslog over UDP is unacknowledged: an event the network drops is
lost, so prefer TLS, which verifies the receiver against the system's CAs (`SSL_CERT_FILE` names a private CA's
bundle). A syslog message longer than a UDP datagram can be (an event whose detail runs to tens of kilobytes) is
refused as content and dead-lettered, never retried. `GET /v1/status` shows each sink's state to the deployment's
callers, and its backlog is in `queues.siem` for each schema.

**Elastic.** Point `RECEIPTDB_SIEM_OTLP_URL` at an Elastic Agent or an OpenTelemetry Collector that exports to
Elasticsearch (Elastic's own distribution of the collector, or the contrib build's `elasticsearch` exporter), or at
Elastic's managed OTLP endpoint with `RECEIPTDB_SIEM_OTLP_HEADERS=authorization=ApiKey%20<key>`. The `receiptdb.*`
attributes become fields; `user.name` is ECS's own. Syslog to an Elastic Agent's syslog input works too.

**Microsoft Sentinel.** Send syslog to a Linux forwarder running the Azure Monitor Agent
(`RECEIPTDB_SIEM_SYSLOG_URL=tcp://forwarder:514`) and collect the `log audit` facility (13) into the Syslog table with
a data collection rule; parse the message as JSON (`parse_json(SyslogMessage)`) in a workspace function.

**Datadog.** Send OTLP to the Datadog Agent with its OTLP receiver on (`DD_OTLP_CONFIG_RECEIVER_PROTOCOLS_HTTP_ENDPOINT=0.0.0.0:4318`
and `DD_OTLP_CONFIG_LOGS_ENABLED=true`): `RECEIPTDB_SIEM_OTLP_URL=http://datadog-agent:4318`. The events arrive as logs
with service `receiptdb`, ready for Cloud SIEM detection rules on `@receiptdb.op` and `@receiptdb.outcome`.

The contract tests run each sink against an OpenTelemetry Collector (its Splunk HEC receiver standing in for Splunk;
`tests/collector.yaml`) in CI.

## Answers in Langfuse and Phoenix

The server can send every answer the default schema records (`POST /v1/answers`, `receipt ask`, the MCP server, the
LangChain and LlamaIndex integrations) to an LLM observability tool as OpenTelemetry spans, so an answer in Langfuse or
Phoenix shows the records it was built from, and an erasure reaches the tool's copy. `pip install 'receiptdb[otel]'`,
then configure one or both:

| Tool | Settings |
|---|---|
| Langfuse (self-hosted, v4) | `RECEIPTDB_LANGFUSE_URL`, `RECEIPTDB_LANGFUSE_PUBLIC_KEY`, `RECEIPTDB_LANGFUSE_SECRET_KEY` (a project's API keys) |
| Arize Phoenix | `RECEIPTDB_PHOENIX_URL`, optional `RECEIPTDB_PHOENIX_API_KEY` (with its authentication on), `RECEIPTDB_PHOENIX_PROJECT` (`receiptdb`) |

**The trace.** Each answer is one trace of two spans, OTLP over HTTP in protobuf:

- `receiptdb.answer` (OpenInference `CHAIN`, a Langfuse `chain` observation): `receiptdb.answer.id`, the transform, the
  destination the inputs were sent to, the grounding score and verdict, an egress violation if there was one, and, as the
  labels allow (below), the question as its input, the answer as its output and the asker as `user.id`;
- `receiptdb.retrieval`, its child (`RETRIEVER`, a `retriever` observation): the records the answer was built from as
  OpenInference's documents (`retrieval.documents.<i>.document.id`, their kind in the document's metadata), which Phoenix
  lists as the retrieval's documents and Langfuse keeps in the observation's metadata. Never their content.

The trace ID is the first 32 hex characters of the answer's ID, so an answer ID from ReceiptDB (a follow-up, an erasure
certificate) finds its trace, and the trace's `receiptdb.answer.id` finds the receipt (`receipt explain <answer ID>` shows what it was built from). Both spans
are at the moment the answer was recorded, without a duration. To see a receipt inside your application's own trace
instead, call the API with a `traceparent` and turn on [tracing](monitoring.md#tracing): the request's span is in your trace.

**What leaves.** With `RECEIPTDB_ANSWER_SPANS_CONTENT=unrestricted` (the default), the question, the answer and the
asker are sent only for an active answer that anyone may read (no readers clause, inherited from its sources) and whose
egress labels allow the tool as a destination: `langfuse` or `phoenix`. A document ingested with `--egress local`
never has its answers' text sent; `--egress local,langfuse` allows Langfuse. `all` sends the text of answers with
readers clauses too (the tool's own access control is then the only one), and `off` sends no text: the IDs and the
receipt's own facts (transform, destination, grounding verdict) still go. An answer's `receiptdb.content` attribute
says whether its text did. Egress labels apply whatever the setting. A retracted answer is still
sent (it was given), without its text.

**Erasure.** With `RECEIPTDB_ANSWER_SPANS_ERASE=on` (the default), each erasure deletes the traces of the answers it
erased, however it was asked for (`/v1/erase`, a DSR platform, a retention policy, a released hold): Langfuse's
`DELETE /api/public/traces` (asynchronous: its worker removes the trace within minutes) and Phoenix's
`DELETE /v1/traces/<trace ID>`. An answer erased before its export ran is never sent. The deletion runs after the
erasure commits, so the certificate's scope names each tool still to delete (`"traces": {"langfuse": "pending"}`) and
`receipt verify-erasure` says later whether it did. A tool that is down is retried until it answers; a deletion it
refuses as content (a key without the right to delete, say) is an erasure not applied there, with a state of its own:
the erase event is dead-lettered alone (`receipt webhook dead-letters --sink langfuse`), `/v1/status` counts it per tool
(`erasures_refused`), as does `receiptdb_answer_spans_erasures_refused` (the chart's `ReceiptDBErasureNotApplied` alerts on anything above 0), and
`verify-erasure` reports it as a problem until a replay applies it. Discarding that dead letter leaves the traces in
the tool. A tool is named from its sink's first round on: an erasure before that (just after a fresh install) names
none, so `verify-erasure` has no line for its traces, though the sink deletes them when its round reads the erase
event. Langfuse answers a key without the right to delete with 403, which is retried like a tool that is down (a new
key ends it, and nothing is dead-lettered); a failure streak of 401, 403, 404 or 410 says the credentials or the URL are
wrong, so the erase events behind it count in `erasures_refused` as well and `verify-erasure` reports the status and
since when as a problem. A streak of any other failure is a wait, and `verify-erasure`'s outstanding line says since when. Copies the tool made elsewhere
(its exports, its backups) are its operator's to handle, as the database's backups are yours
([Backups and erasure](backup-restore.md#backups-and-erasure)); turning the hook off leaves erased answers' text in the tool.

**Delivery.** Each tool is delivered to like a [SIEM sink](#exporting-the-audit-log-to-a-siem): at least once, in the
log's order, from a position kept in the default schema (`spans:langfuse`, `spans:phoenix`), by one replica at a time,
retried with backoff while the tool is down (`receiptdb_answer_spans_retry_seconds`), and an answer the tool refuses as
content dead-lettered (`receipt webhook dead-letters --sink langfuse`). Sending again writes the same spans (their IDs
are the answer's). A tool first configured starts with the answers recorded from then on
(`RECEIPTDB_ANSWER_SPANS_FROM=start`: every answer the log holds). `GET /v1/status` shows each tool's state to the
deployment's callers, `queues.answer_spans` its backlog, and `/metrics` the same four gauges as a SIEM sink's
(`receiptdb_answer_spans_pending_events`, `_lag_seconds`, `_dead_letters`, `_retry_seconds`, by sink), and
`receiptdb_answer_spans_erasures_refused`.

Enterprise tenants' answers are not sent: the tools are configured for the deployment, and a tenant's answers in a
project the deployment's staff read would cross the tenant's boundary. Sealed questions and answers (crypto-shredding)
are opened for the spans with the deployment's key, as a request opens them.

The contract tests run against a live Phoenix 20.19 in CI and against a stand-in for Langfuse that decodes what it
receives; they have also been run once by hand against a self-hosted Langfuse 4.50 (its `docker-compose.yml`, with `LANGFUSE_INIT_*`
creating the project and its keys), with no committed record: `RECEIPTDB_TEST_LANGFUSE_URL=http://127.0.0.1:3000` runs that test.

## Lineage in a data catalog (OpenLineage)

The server can send what the default schema's log records to a data catalog as [OpenLineage](https://openlineage.io/)
run events, so ReceiptDB appears in the lineage graph beside the rest of your data: Marquez, DataHub, or any catalog
that takes OpenLineage over HTTP. OpenLineage describes jobs and datasets, not records: the catalog shows which kinds of
records were made from which, by what, when and how many, and the ledger keeps the record-level lineage
(`receipt explain <id>`, `GET /v1/records/{id}/lineage`).

| Catalog | Settings |
|---|---|
| Marquez | `RECEIPTDB_OPENLINEAGE_URL=http://marquez:5000` (a base URL gets OpenLineage's `/api/v1/lineage`) |
| DataHub | `RECEIPTDB_OPENLINEAGE_URL=http://datahub-gms:8080/openapi/openlineage/api/v1/lineage`, and `RECEIPTDB_OPENLINEAGE_API_KEY` (a personal access token) when its metadata service authentication is on |

`RECEIPTDB_OPENLINEAGE_NAMESPACE` names the deployment in the catalog (default `receiptdb://<database host>:<port>`, the
host and port the export connects to: set it where they may change, since a failover or a renamed service would start
the deployment's datasets and runs again under a new name), and `RECEIPTDB_OPENLINEAGE_OWNERS` (`team:data,user:jdoe`)
the owners of its jobs and datasets. DataHub shows the
datasets on a `receiptdb` platform by their names alone, without the namespace's host: two deployments whose database
and schema share names share datasets there, unless DataHub's OpenLineage endpoint is given a platform instance for
each.

**Datasets.** One per record kind in the schema, named `<database>.<schema>.<kind>`: `receipt.receipt.source` (the default database and schema),
`.chunk`, `.embedding`, `.answer`, and any other kind you write. Each carries the fields of a record (`schema`), the
Postgres database it lives in (`dataSource`), its type (`TABLE`, subtype the kind: `EMBEDDINGS` for embeddings) and a
description.

**Jobs and runs.** Each event of the log is a run (a START and a COMPLETE at the event's time):

| Event | Job | Reads, writes |
|---|---|---|
| A source ingested | `<schema>.ingest` | writes `source` |
| A derivation (one, or a batch: a run per kind and transform) | `<schema>.<kind>.<transform>`, e.g. `receipt.chunk.split:800`, `receipt.answer.rag:claude` (a parenthesis or a comma in a transform or a kind is percent-encoded, as DataHub's URNs need; the exact string is in `receiptdb_records`) | reads its inputs' kinds, writes its kind, with column lineage (content from content, labels from labels) |
| An erasure, retraction, supersession, staleness, quarantine, release, restore, relabel | `<schema>.erase`, `.retract`, `.supersede`, ... (a retraction or supersession by ID or by part under the same job; `receiptdb_records` has the exact operation) | writes the kinds it changed, with how many records of each |
| A model cutover; the vectors rebuilt or sealed | `<schema>.cutover`, `.rebuild_vectors`, `.seal_vectors` | `embedding`, with its lifecycle change (`ALTER`, `OVERWRITE`) |

Runs are not nested (OpenLineage's `parent`): DataHub refuses a parent named by a producer other than OpenLineage's
own clients, Airflow or Trino, and the datasets already link source, chunk, embedding and answer in the graph. Each run
also carries `receiptdb_records` (the event's ID, the operation,
the number of records and the first 100 IDs: look them up in the ledger) and the labels of the records it wrote as tags
(`trust`, `license`, `pii`, `ai_generated`, `unknown_provenance`, `data_subjects`, restricted `readers` or `egress`), as the export reads them.
An erasure's run carries `receiptdb_erasure`: the **certificate's ID** (the `id` in both forms of the certificate), the
records erased and held, the answers affected, whether a URI or a data subject was erased, and the DSR request when a
privacy platform asked. Their schema:
[ReceiptdbFacets.json](https://counterfoillabs.com/openlineage/receiptdb/1-0-0/ReceiptdbFacets.json).

**What leaves.** Kinds, transforms, counts, record IDs, label values, and a URI's keyed hash as a run's subset
condition. Never content, a URI, a reason, an asker or a data subject: an erasure has nothing to reach in the catalog.
Holds, approvals, access denials and the log's other events send nothing.

**Delivery.** Like a [SIEM sink](#exporting-the-audit-log-to-a-siem): asynchronous (a write never waits for the
catalog), at least once, in the log's order, from a position kept in the default schema (`lineage:openlineage`), by one
replica at a time, retried with backoff while the catalog is down, and an event it refuses as content dead-lettered
(`receipt webhook dead-letters --sink openlineage`). A run's ID comes from its event (a UUIDv7 at the event's time), so
sending again updates the same runs. A catalog first configured gets the log from then on
(`RECEIPTDB_OPENLINEAGE_FROM=start`: the whole log). `GET /v1/status` shows the export's state to the deployment's
callers, `queues.openlineage` its backlog, and `/metrics` `receiptdb_openlineage_pending_events`, `_lag_seconds`,
`_dead_letters` and `_retry_seconds`. Each run is two requests (OpenLineage's HTTP endpoints take one event at a time):
an ingest of many small documents is many runs.

Enterprise tenants' logs are not sent: the catalog is configured for the deployment, and a tenant's lineage in it would
cross the tenant's boundary.

Every event the export writes is validated in the tests against the OpenLineage 1.53 specification's schemas, and
delivered to a live Marquez 0.50 in CI (its lineage graph and the erasure run's facets read back). They have also been run
once against DataHub v1.7.0.1 (its quickstart compose file, `--profile quickstart`, GMS only, about 4 GB):
`RECEIPTDB_TEST_DATAHUB_URL=http://127.0.0.1:8080` runs that test, which reads back the datasets, the jobs, and a
job's inputs, outputs and column lineage. DataHub shows OpenLineage's lineage, schema, ownership and documentation; it
reads neither the tags nor ReceiptDB's own facets, which Marquez shows.
