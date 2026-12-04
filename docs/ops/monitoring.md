# Monitoring

For operators watching a deployment: the logs, tracing, the metrics and the alerts on them, the health and readiness
probes, the safe defaults, and the support bundle to attach to a ticket.

## Monitoring and safe defaults

- **Logs** (<a id="logs"></a>): the server and the CLI write one line per event to stderr, as text or as JSON
  (`RECEIPTDB_LOG_FORMAT`; the container image uses JSON), at `RECEIPTDB_LOG_LEVEL`. Every request has an ID:
  the caller's `X-Request-ID` header when it's a printable string of up to 128 characters, else a new one; it's
  echoed in the response's `X-Request-ID` header (Starlette's own 500 page is the exception) and carried by
  every line the request produces, so a client's report and the server's logs meet. One access line per
  request (`logger` `receiptdb.access`, `event` `request`) replaces uvicorn's, with the route template, never the
  raw path, as the line an unhandled error writes; `/health`, `/ready` and `/metrics` aren't access-logged. A text
  line escapes control characters (`\n` as the two characters), so no value starts a line of its own. uvicorn's own lines go through the same
  handler. httpx's request line (an outbound call to a model provider, a source or a key service) is shown at
  `debug` only, with each URL's query cut to `?…`, since a query can carry a credential (an Azure SAS token). JSON fields: `ts` (UTC, ISO 8601), `level`, `logger`, `msg`, `request_id` (inside a request), and on
  access lines `method`, `route`, `status`, `duration_ms`, `tenant` (Enterprise, when the key names one) and
  `client`; `receipt serve`'s start line (`logger` `receiptdb.server`, `event` `start`) has `version`, `edition`
  (`community` or `enterprise`), with a licence `licensee`, `license_expires` and `license_status` (`active`, `grace`,
  `lapsed`), then `host`, `port`, `workers` and `pooler`; `exc` carries a traceback when one was logged; extra fields a record was given appear as they
  are. The text format is `<ts> <LEVEL> <logger> [<request_id>] <msg> key=value...`. Unhandled errors are
  logged with their traceback under the request's ID before the 500 is sent. A reverse proxy in front logs what it
  receives, query strings included: `GET /v1/records`' `principals` and `user` there are principal names, not secrets.
- **Tracing** (<a id="tracing"></a>): optional, `pip install 'receiptdb[otel]'` and `RECEIPTDB_TRACING=on`, with the
  collector named by the OpenTelemetry SDK's own variables (`OTEL_EXPORTER_OTLP_ENDPOINT` and friends). One
  server span per request, named by the route template (`POST /v1/retract`), with `http.route`,
  `http.response.status_code`, `receiptdb.request_id` and `receiptdb.tenant`; the caller's `traceparent` is
  honoured, so a request joins the agent's trace. One client span per database statement (`db.query`,
  `db.operation` the leading keyword; the text only with `RECEIPTDB_TRACING_STATEMENTS=on`). One span per
  cascade (`receiptdb.cascade` with `receiptdb.op` and `receiptdb.records`), so a slow retraction shows its
  statements under it. Spans leave the process only when tracing is on; off, nothing is installed on the
  request path. Answer receipts go to LLM observability tools as spans of their own: [Answers in Langfuse and
  Phoenix](integrations.md#answers-in-langfuse-and-phoenix).
- **Metrics:** `GET /metrics` serves Prometheus metrics: request counts and latency by route
  template, records changed by lifecycle operations, connection pool usage, the concurrency gate
  (`receiptdb_gate_requests_total` by outcome: `admitted`, `queued`, `shed` after waiting,
  `dropped` because the client disconnected while waiting, `tenant_limited`; before the gate, while a request's
  body arrives, `body_late` and `body_displaced` (408) and `body_busy` (503)), and build info. A
  rising `shed` or `queued` count means the process needs more connections or more replicas; a rising
  `body_displaced` or `body_late` count means clients are sending bodies slowly (a slow-upload flood, or large
  bodies over a slow link: see `RECEIPTDB_BODY_TIMEOUT`), and `body_busy` that whole bodies waiting their turn hold
  `RECEIPTDB_BODY_BUFFER_BYTES` (the same cure as `shed`). A request whose client left before it was served, while
  its body arrived or while it waited its turn, is counted with status `499` in `receiptdb_http_requests_total`
  (route `unmatched`): nobody was answered, and it is no server error.
  `receiptdb_key_store_unavailable_total` (Enterprise crypto-shredding with a separate key store) counts the erasures
  by subject the process failed, nothing erased, because the key store didn't answer within 5 s: each was answered
  503 or left deferred to be retried, so a rising count means the key store needs looking at. With sealed vectors, one that failed after the key store had destroyed a key also brings a full rebuild of the search copy, searches answering 503 `VectorsUnavailable` meanwhile (in that process at once, every replica at its next start). The
  operational metrics, which a scrape never queries the database for: a thread of each process's own, on one direct
  connection of its own (`RECEIPTDB_DIRECT_DSN`, or `RECEIPTDB_DSN`), samples them at start and then every 10 s
  while the process is scraped, and a scrape serves the last sample at once, so a burst of scrapes costs the database
  nothing. How long a process counts as scraped is learned from the gaps between its own scrapes (with several workers
  behind one port, each is scraped only every few minutes): four times the longest recent gap, at least two minutes
  and at most two hours, and two hours from a start until it has seen eight gaps. Unscraped for longer, the thread
  closes its connection and runs no statement until the next scrape, which is served the sample from before the idle spell and wakes the thread to
  refresh at once (the scrape after has the new one). `receiptdb_metrics_sample_age_seconds` is the served sample's
  age: at most about 10 s while scraped, larger on the first scrape after an idle spell or while samples fail, and -1
  before the first sample after a start (the operational gauges are then absent). A failed sample keeps the last one,
  which ages, and counts in `receiptdb_metrics_sample_failures_total`. `receiptdb_metrics_sample_overdue_seconds` is how
  far the sampler is behind its timer: 0 while it keeps up and on the first scrape after an idle spell, growing while
  samples fail or one hangs. It is the worst of the workers behind the process's `receipt serve` address (they share
  their samplers' state in a directory under `XDG_RUNTIME_DIR` or the temporary directory: `/tmp`, an `emptyDir` in
  the chart; made 0700, and refused with a warning if another user owns it or others can write to it), so whichever
  worker answers a scrape reports a stuck one. Workers started by bare `uvicorn --workers` (or gunicorn) rather than
  `receipt serve` share nothing: each reports its own lag, and a stuck one shows only on the scrapes it answers; the chart alerts on it (`ReceiptDBMetricsSampleStale`, below), not on the age. So these gauges trail the database by up to about 10 s: a write,
  a delivery or a chained event shows in them at the next sample, not at the next scrape. The operational metrics
  are: the
  re-derivation queue (`receiptdb_rederive_queue_pending`, `_oldest_seconds`), the sealed vectors the
  last rebuild kept out of search because it couldn't open them (`receiptdb_sealed_vectors_kept_out`: a key store
  restored to an earlier point than the ledger; nothing is deleted, and they are added back at
  the next start once the right key store is in place; Enterprise sealed vectors), the search hits left out because
  their sealed content couldn't be opened (`receiptdb_search_hits_left_out_total`, counted as each search's warning
  counts them, so every answer is built from content the ledger can read; Enterprise crypto-shredding), the subject keys a
  separate key store lacks that the ledger's content is sealed under, or holds alive after the ledger destroyed them, as the last refused write found
  them (`receiptdb_key_store_behind`, by schema: above 0, writes that would create or use those keys answer 503
  `KeyStoreBehind`; alert on it; [a key store behind the ledger](backup-restore.md#a-key-store-behind-the-ledger)), the personal-data detector's proposals nobody has decided
  (`receiptdb_pii_candidates_proposed`, `_oldest_seconds`; [personal-data detection](../guides/content-safety.md#personal-data-detection)), how long the oldest
  source a scanner holds (flagged, or couldn't screen) has waited for review (`receiptdb_scanner_held_oldest_seconds`;
  [quarantine](../runbooks/quarantine.md)), the deferred DSR requests that can lose a deadline: waiting only on
  `receipt retention` (`receiptdb_dsr_requests_due_oldest_seconds`) and a platform not yet told
  (`receiptdb_dsr_requests_unreported_oldest_seconds`; [dsr-deferred](../runbooks/dsr-deferred.md)), the change-feed
  events webhooks haven't delivered (`receiptdb_webhook_pending_events`, `receiptdb_webhook_lag_seconds`), the events
  a receiver refused and that are no longer retried (`receiptdb_webhook_dead_letters`) and how long an endpoint has
  been failing (`receiptdb_webhook_retry_seconds`, 0 while it delivers: alert on it), the events the Enterprise
  tamper-evident chain hasn't appended yet (`receiptdb_chain_pending_events`) and how far behind it is
  (`receiptdb_chain_lag_seconds`: alert on it, since an event isn't tamper-evident until chained; and
  `receiptdb_chain_sweep_chained_total`, the events the chainer's five-minute sweep found that its probe hadn't, which
  stays near zero), the same four for
  each SIEM sink (`receiptdb_siem_pending_events`, `_lag_seconds`, `_dead_letters`, `_retry_seconds`, by tenant and
  sink), all per tenant, and for each answer-span sink (`receiptdb_answer_spans_*`, by sink); each Enterprise connector's
  last sync, by tenant and connector (`receiptdb_connector_success_age_seconds`, `_interval_seconds`, `_last_sync_ok`,
  `_last_sync_items`, and for one with a change feed `_cursor_age_seconds`, `_cursor_lapses`, `_dirty_items`,
  `_parked_items`, `_dirty_oldest_seconds`, `_full_every_seconds`, `_full_sync_age_seconds`, and for an object store's event queue
  `_feed_messages{kind}`, `_feed_capped`, `_feed_missed`;
  [enterprise/connectors/operations.md](../enterprise/connectors/operations.md)); each import's last run, by tenant and source (the import's
  prefix: the store's address and collection, `qdrant://qdrant:6333/docs`), how long since one ended ok and whether
  the last did (`receiptdb_import_success_age_seconds`, `receiptdb_import_last_run_ok`;
  [importing from another vector store](../guides/importing.md#importing-from-another-vector-store)); how long since a OneTrust poll last
  succeeded, on any replica (`receiptdb_onetrust_success_age_seconds`, `_interval_seconds`; [data-subject requests](../compliance/dsr.md#data-subject-requests)) and this
  process's polls and subtasks by outcome (`receiptdb_onetrust_polls_total`, `receiptdb_onetrust_subtasks_total`); access denials (`receiptdb_access_denials_total` by tenant, status and whether each was
  recorded or suppressed); users' groups asked of an Enterprise authorization engine (`receiptdb_authz_lookups_total`
  by engine and outcome: `error` counts requests whose user got no groups because the engine gave no answer, so alert
  on its rate); this process's
  deliveries, failed rounds, dead-lettered events and rounds another session's lock kept waiting
  (`receiptdb_webhook_events_total` by tenant and outcome: `delivered`, `failed`, `dead_lettered`, `busy`) and
  whether its webhook scheduler runs (`receiptdb_webhook_deliverer_up{role="scheduler"}`), cascade duration and size per operation (`receiptdb_cascade_duration_seconds`,
  `receiptdb_cascade_records`), the pool's cumulative wait and usage time
  (`receiptdb_db_pool_wait_seconds_total`, `_usage_seconds_total`, `_requests_total`,
  `_requests_queued_total`), requests per tenant (`receiptdb_tenant_requests_total`), background work that failed in one ledger and is tried
  again (`receiptdb_background_failures_total` by tenant and task: `prepare`, `chain`, `index`, `search_retirement`; and `receiptdb_search_retire_held_seconds` by tenant, how long taking retracted records out of what search reads has waited on a transaction left open, 0 when it isn't, with a warning in the log once an hour past ten minutes; `unknown` for a ledger whose tenant can't be listed, such as one removed while it was being prepared), and the ledgers whose
  preparation failed and waits for its retry (`receiptdb_tenants_not_ready`; `GET /v1/status` names them in
  `tenants_not_ready`, to the deployment's callers), and the new database incarnations this process saw
  (`receiptdb_database_incarnations_total`: a crash restart, failover or physical restore, each followed by the rebuild
  of every sealed ledger's search copy, [postgres.md](postgres.md#after-a-crash-failover-or-restore)) with the ledgers
  still waiting for a worker (`receiptdb_prepare_queue_ledgers`), and whether a synchronous standby confirms
  each commit (`receiptdb_database_synchronous_replication`, read every 15 s by the server's database watch: 1 yes, 0
  no, -1 standbys stream but their state needs `pg_monitor` to read, or not read yet; logical replication connections,
  base backups (`pg_basebackup`) and WAL archivers (`pg_receivewal`, Barman's) aren't standbys; a single node and storage-level managed HA read 0, [postgres.md](postgres.md#high-availability)),
  the commits that have waited 10 s or more for a synchronous standby that doesn't confirm
  (`receiptdb_database_commits_waiting_for_standby`), and whether `RECEIPTDB_DIRECT_DSN` reaches the database
  `RECEIPTDB_DSN` does (`receiptdb_database_direct_dsn_matches`: 1 yes, 0 no or failing, -1 not checked). The chart
  ships an alert on each, and on a new incarnation (below); the log says the same in words, at once and again while it
  lasts: `commits are waiting for a synchronous standby` every minute, `synchronous replication stopped` (and any
  replication warning) every 10 minutes, `RECEIPTDB_DIRECT_DSN reaches a different database` every minute. Where `pg_stat_statements` is installed in
  ReceiptDB's database, the server also counts the extension's deallocation passes since its last reset
  (`receiptdb_statements_deallocations_total`: each drops about 5% of `pg_stat_statements.max`; the whole database
  server's count, read once a minute, the same in every process): rising, the setting is too small for the tenants
  ([scaling.md](scaling.md#sizing)). Without the extension there, the counter doesn't appear. A ledger whose rebuild another process is running isn't
  counted as not ready. What a sample costs: one transaction per ledger with `jit` off (a
  compile the cost estimate switches on would cost more than the statements). The scanner gauge probes a record per
  flagged or errored verdict, so its cost grows with the `error` verdicts a detector keeps on active sources
  (`RECEIPTDB_PII_ON_ERROR=allow`, each until its source's next write) as well as with the holds: a detector down for
  a day on a busy ingest makes each sample slower until those sources are written again. The two DSR gauges are
  computed once a minute, not every sample, each open request's records found through indexes, and cost next to
  nothing with no request open. Those are the steady state: for the minutes after a bulk write of subjects (an
  import, a wide `pii promote`), until autovacuum merges the subjects index's pending list, a DSR sample costs several
  times as much, still once a minute. Labels
  never carry record IDs, URIs or users (a connector's label is its name, an import's the store's address it reads,
  never a point's); a tenant is labelled by its name in every
  series (`default` for the default schema), bounded to `RECEIPTDB_METRICS_TENANTS` (100)
  distinct tenants per process, the rest counted as `other`. `GET /v1/status` reports the same
  queue figures (`queues`) and the caller's webhook endpoint (`webhooks`: from its state row, so the same from every replica). With the API authenticated, the endpoint needs
  `RECEIPTDB_METRICS_TOKEN` as a bearer token (401 without it; `RECEIPTDB_METRICS_PUBLIC=1` serves it open), or
  `RECEIPTDB_METRICS=off` removes it. Metrics are per process. The Helm chart's `prometheusRule.enabled` adds a
  PrometheusRule (for the Prometheus Operator) with twenty-four alerts, and two more when asked for, each firing after its condition has held for
  the time given; `prometheusRule.labels` lets the operator's `ruleSelector` find it. This is the one list of them:

  | Alert | Fires when | For | Runbook |
  |---|---|---|---|
  | `ReceiptDBConnectorSyncOverdue` | an Enterprise connector's copy hasn't been kept current for `prometheusRule.connectorMissedIntervals` (3) of its intervals (a watcher's interval is its `--poll`): no pass has succeeded, and no full sync's interleaved pass has read the feed, or retractions are parked over the limit (`parked_items`), or the last full sync didn't complete ([enterprise/connectors/change-feeds.md](../enterprise/connectors/change-feeds.md)) | 5 min | Enterprise 1.0.0 |
  | `ReceiptDBConnectorSyncErrors` | every sync of a connector has had documents fail for `prometheusRule.connectorErrorsFor` (6h): their new and changed content isn't landing | that long | Enterprise 1.0.0 |
  | `ReceiptDBConnectorDirtyStuck` | a connector with a change feed has held an item it can't apply for that many of its full syncs | 5 min | Enterprise 1.0.0 |
  | `ReceiptDBConnectorFeedMissed` | an object store's full sync found changes its event queue never delivered, at two daily full syncs in a row | 25 h | Enterprise 1.0.0 |
  | `ReceiptDBAuthzWatchOverdue` | the authorization engine's watcher hasn't read its feed for that many of its polls | 5 min | Enterprise 1.0.0 |
  | `ReceiptDBAuthzDirtyStuck` | an engine object has failed to apply for that many polls | 15 min | Enterprise 1.0.0 |
  | `ReceiptDBAuthzWatchMissing` | a connector reads its readers from the engine and no watcher has ever run | 15 min | Enterprise 1.0.0 |
  | `ReceiptDBRecheckFailing` | more than `prometheusRule.recheckFailingShare` (0.05) of a connector's live rechecks get no answer (error, timeout, throttled) | 10 min | Enterprise 1.0.0 |
  | `ReceiptDBRecheckUnconfigured` | a rechecked connector can't be built by the API server | at once | Enterprise 1.0.0 |
  | `ReceiptDBRecheckOverloaded` | rechecked reads answer 503 because a process is at `RECEIPTDB_RECHECK_CONCURRENCY` | 5 min | Enterprise 1.0.0 |
  | `ReceiptDBOneTrustPollOverdue` | no OneTrust poll has succeeded for `prometheusRule.onetrustMissedIntervals` (3) of its intervals | 5 min | [onetrust](../runbooks/onetrust.md) |
  | `ReceiptDBChainLagging` | a tenant's oldest unchained event is older than `prometheusRule.chainLagSeconds` (600) | 5 min | Enterprise 1.0.0 |
  | `ReceiptDBKeyStoreBehind` | a separate key store lacks subject keys the ledger's content is sealed under (restored to an earlier point), so writes that would create or use them are refused: `receiptdb_key_store_behind` above 0 (critical) | 1 min | Enterprise 1.0.0; meanwhile [backup-restore](backup-restore.md#a-key-store-behind-the-ledger) |
  | `ReceiptDBWebhookLagging` | a tenant's oldest undelivered webhook event is older than `prometheusRule.webhookLagSeconds` (3600) | 5 min | [webhooks](../runbooks/webhooks.md) |
  | `ReceiptDBWebhookDeadLetters` | a tenant's webhook receiver refused an event through every retry, so it is no longer sent (`receiptdb_webhook_dead_letters` above 0) | 15 min | [webhooks](../runbooks/webhooks.md) |
  | `ReceiptDBWebhookDelivererDown` | no replica's delivery thread runs (`receiptdb_webhook_deliverer_up` 0 everywhere it is reported): webhooks, SIEM, answer-span and OpenLineage deliveries have stopped (severity critical) | 10 min | [webhooks](../runbooks/webhooks.md) |
  | `ReceiptDBErasureNotApplied` | an LLM observability tool refused to apply an erasure (`receiptdb_answer_spans_erasures_refused` above 0): erased answers' traces are still in it | 5 min | [answer-spans](../runbooks/answer-spans.md) |
  | `ReceiptDBAnswerSpansLagging` | an answer-span sink's oldest event not yet passed is older than `prometheusRule.answerSpansLagSeconds` (3600): traces and their erasures wait | 5 min | [answer-spans](../runbooks/answer-spans.md) |
  | `ReceiptDBTenantNotReady` | a ledger's preparation has failed and waits for its retry | 15 min | [tenant-not-ready](../runbooks/tenant-not-ready.md) |
  | `ReceiptDBPiiCandidatesWaiting` | a proposed data subject has waited longer than `prometheusRule.piiCandidatesWaitingSeconds` (a week) for a person to promote or dismiss it (severity info) | 1 h | [pii-candidates](../runbooks/pii-candidates.md) |
  | `ReceiptDBScannerHolds` | a source an ingestion scanner flagged or couldn't screen has waited longer than `prometheusRule.scannerHoldsSeconds` (a day) for review (`receiptdb_scanner_held_oldest_seconds`) | 15 min | [quarantine](../runbooks/quarantine.md) |
  | `ReceiptDBDsrDue` | a deferred DSR request's records have been free to erase (no hold or retention requirement keeps them) for longer than `prometheusRule.dsrDueSeconds` (two days) and no `receipt retention` run has erased them | 15 min | [dsr-deferred](../runbooks/dsr-deferred.md) |
  | `ReceiptDBDsrUnreported` | a DSR platform hasn't been told a request's deferral (OneTrust) or its completion for longer than `prometheusRule.dsrUnreportedSeconds` (3600) | 15 min | [dsr-deferred](../runbooks/dsr-deferred.md) |
  | `ReceiptDBImportOverdue` | only with `prometheusRule.importSuccessAgeSeconds` set (0, off, by default: a one-off import would alert for ever): a scheduled import's last ok run is older than that ([importing from another vector store](../guides/importing.md#importing-from-another-vector-store)) | 5 min | [imports](../runbooks/imports.md) |
  | `ReceiptDBRederiveBacklog` | only with `prometheusRule.rederiveOldestSeconds` set (0, off, by default: the queue is drained by your own worker): a derivative has waited longer than that to be rebuilt | 15 min | [rederive](../runbooks/rederive.md) |
  | `ReceiptDBCommitsWaitingForStandby` | commits have waited 10 s or more for a synchronous standby that doesn't confirm (`receiptdb_database_commits_waiting_for_standby` above 0): writes block, then answer 503; reads go on (severity critical) | 1 min | [database-failover](../runbooks/database-failover.md) |
  | `ReceiptDBMetricsSampleStale` | a process's operational sampler is over 4 minutes behind its timer (`receiptdb_metrics_sample_overdue_seconds`, the worst of the workers behind the pod's port, so every scrape carries it): its samples fail (`receiptdb_metrics_sample_failures_total` rises, and the log says why) or one hangs, so the lag and queue gauges hold old values and their alerts can't fire | 1 min | [database-failover](../runbooks/database-failover.md) |
  | `ReceiptDBDirectDsnMismatch` | `RECEIPTDB_DIRECT_DSN` reaches another database than `RECEIPTDB_DSN`, or fails while it answers (`receiptdb_database_direct_dsn_matches` 0): delivery, exports and index builds stop or use the wrong database (severity critical) | 2 min | [database-failover](../runbooks/database-failover.md) |
  | `ReceiptDBSynchronousReplicationLost` | no standby confirms commits (`receiptdb_database_synchronous_replication` 0): with `prometheusRule.synchronousStandby` set, whenever that is so; otherwise only after a standby did in the last week (a fall back to asynchronous), since a single node and storage-level HA read 0 too | 5 min | [database-failover](../runbooks/database-failover.md) |
  | `ReceiptDBDatabaseNewIncarnation` | the database restarted after a crash, failed over or was restored (`receiptdb_database_incarnations_total` rose; severity info) | at once | [database-failover](../runbooks/database-failover.md) |

  Each Community alert's description says what it means, and its `runbook_url` links the page that says what to do
  ([runbooks](../runbooks/README.md); `prometheusRule.runbookBaseUrl` points them at a mirror, and is how to link them until a release's tag of the public repository carries the pages). Enterprise's alerts gain
  their pages with Enterprise 1.0.0; until then their descriptions in the chart say where to look.
- **Health:** `GET /health` returns `{"ok": true, "version": ...}` without authentication: the process is
  up (liveness; it doesn't touch the database, so an outage doesn't restart replicas). `GET /ready`
  returns 200 when the database answers within 2 s and takes writes (503 on a standby or a read-only database) and the default schema is the version this release expects (tenant schemas are not checked),
  and 503 otherwise (readiness, for load balancers: a replica whose database was restored from an older
  release, or that another release's upgrade hasn't reached, takes no traffic). In Enterprise, each tenant
  has a readiness of its own, which never takes a replica out of load balancing: `GET /v1/tenants/{name}/ready`
  (the `admin` scope; a tenant's own key or user may ask only about that tenant; the API key and the default schema's admins about any) returns 200 when the tenant's schema and its licensed
  components are no older than the versions this release expects (newer is the rolling-upgrade window, as for `/ready`), a query in its schema answers, and, with
  `RECEIPTDB_SEAL_VECTORS`, its vectors are sealed and their search copy rebuilt (and, with a separate key store,
  checked against its destroyed keys, as a search is); 503 with the reasons in
  `detail` otherwise (a tenant's conversion runs in the background after a start, so it can be 503 for a
  while then), and 404 for a tenant that doesn't exist. Its `vectors` field says where they stand: `unsealed`,
  `sealing`, `rebuilding` (the search copy is being rebuilt after a crash, failover or restore), `checking` (the
  search copy is there but not yet checked against the key store: they differ, as after a restore, and it is
  rebuilt, or the key store can't be reached) or `sealed`; the tenant's searches answer 503 in `rebuilding` and
  `checking` alike. A check that finds the vectors unfinished asks for their conversion or rebuild, in the background. The Helm chart wires
  `/health` as the liveness probe, `/ready` as the readiness probe (with a 5 s timeout: `/ready` can take about 4 s to
  answer while the database is slow, a 2 s wait for a connection and one retry, so give your own probe or load
  balancer's health check at least that), and a startup probe on `/health`
  that gives the API's start up to ten minutes before liveness applies; the schema upgrade runs before it, in the
  `migrate` init container, which no probe times. `GET /v1/status` (authenticated) adds the schema version, record counts, the queues and the
  caller's webhook endpoint. Neither scans a table, so polling them costs the same at any size. `/ready`'s index
  check stops counting at the index's threshold (5,000 vectors). `/v1/status`'s record counts and the index's
  `vectors`, `retired` and `to_retire` are exact counts: while the records and vectors tables are at most 16 MB each
  call takes them (`counts`: `exact`); past that, it serves the last count a background count took (`cached`, with
  `counted_at` and `counts_age_s`) and queues the next once that one is older than `RECEIPTDB_STATUS_COUNTS_INTERVAL`
  (300 s). `RECEIPTDB_STATUS_COUNTS_WORKERS` (1) per server process count the queue, one tenant at a time each, on a
  direct connection with a 60 s statement timeout and a 5 s lock timeout (the operator's `RECEIPTDB_STATEMENT_TIMEOUT`
  and `RECEIPTDB_LOCK_TIMEOUT` where higher; each bounds one statement, and a count is two scans, so it can take
  about two minutes), and nothing is counted while nobody polls status. Each process counts on
  its own, so two answers from different workers or replicas can carry different `counted_at`. A count that fails is
  reported in `counts_error` (`at`, the server process's clock in UTC, and to the deployment's callers the `error`) and queued again by the next poll a
  minute later. Until a large ledger's first count is in, `counts` is `pending`: `records` is empty,
  `records_estimate` and the index's `vectors` are PostgreSQL's row estimates of the records and vectors tables
  (every model's vectors; null while PostgreSQL has no estimate), `retired` and `to_retire` are absent, and
  `ann_index.approximate` is true. Neither status nor `/ready` waits more than 100 ms for a lock on a table or
  index: while one is held (a search-copy rebuild's TRUNCATE of vectors, an index dropped or rebuilt, a
  migration), the figures that need it are null (`records_estimate`, `ann_index.vectors`, `needed`,
  `index_bytes`, a queue's figure), `ann_index.state` is `unknown` when its catalog can't be read, counts are
  `pending` instead of counted inline, and `schema_version` is the one the process last read; both answer 200.
  A database that doesn't answer at all (PgBouncer up with its PostgreSQL down, which holds a statement for its
  `query_wait_timeout` and drops a cancel) makes `/ready` answer 503 within about 4 s and status within about
  10 s: the server closes the connection it waited on, client side.
  `receipt status` and `receipt index status --json` count when they run.
- **No accidental open servers:** `receipt serve` refuses to listen beyond `localhost` without
  authentication (`RECEIPTDB_API_KEY`, Enterprise scoped keys or SSO).
  `RECEIPTDB_ALLOW_UNAUTHENTICATED=1` overrides this, for a trusted private network only. Such a server answers only
  the loopback names unless `RECEIPTDB_ALLOWED_HOSTS` lists the names it is reached by (its probes' included), and
  refuses a state-changing request another site's page sent: a browser on the same machine can't use it.
- **Upgrades:** see [upgrading.md](upgrading.md). Replicas can start together: schema changes run
  once, under a lock, each migration in its own transaction.

## The support bundle

One archive to attach to a support ticket, made two ways by the same code:

    receipt support-bundle                      # writes receiptdb-support-<time>.tar.gz here; --out FILE, or - for stdout
    curl -fsS -H "Authorization: Bearer $RECEIPTDB_API_KEY" -o bundle.tar.gz http://localhost:8000/v1/support-bundle
    kubectl exec deploy/receiptdb -- receipt support-bundle --out - > bundle.tar.gz

The route needs the deployment's credential, the `admin` scope: the API key, or with Enterprise a default-schema
admin. A tenant's key or user is refused (403: the archive covers every tenant and the deployment's settings), and so
is every caller of a server running without authentication (`RECEIPTDB_ALLOW_UNAUTHENTICATED`): take the bundle with
`receipt support-bundle` there. One bundle is made at a time per process (another request meanwhile answers 429 with
`Retry-After: 5`), and each one taken writes an INFO line with who took it, its size and the request ID. It isn't an
MCP tool. `receipt support-bundle` never contacts the server: it reads its own environment (on the server's host or in
its pod, the server's) and the database through `RECEIPTDB_DIRECT_DSN` when set, else `RECEIPTDB_DSN`.

It is bounded so it can be taken during an incident: each statement and lock wait of a ledger's check stops at 5
seconds, the check is cancelled 5 seconds after it starts, and a ledger so stopped is listed as `unchecked`; the server checks at most two ledgers at a time (one with a pool
of fewer than eight connections), each on a pooled connection it waits at most 2 seconds for; no check starts more than
60 seconds after the first; past 1,000 ledgers the rest are counted, not checked. `manifest.json` says how many were
checked, left unchecked and counted. On a large or slow deployment the route's one response can take up to about 80
seconds (the 60-second budget, the last ledgers' 5, and the database, tenants and control schema reads), longer than
an ingress's usual read timeout (nginx's 60 seconds, many cloud load balancers' 30), which cuts the archive so `tar`
refuses it: there, take it with `kubectl exec … -- receipt support-bundle --out -` as above, past the ingress.

The archive is a folder of files; `README.txt` in it says what this section says from here on.

What each file holds:
- manifest.json: the bundle's format, when and by which process it was made (the CLI or the server, the host name, the process ID, the number of workers), how many ledgers were checked, left unchecked or only counted, and each file's SHA-256.
- versions.json: ReceiptDB's, Python's and the platform's versions, the packages that decide behaviour, psycopg's implementation and libpq's version, and with Enterprise the licence's features, status and expiry (never the licence key) or, with no licence in force, why: absent, invalid or a version mismatch.
- database.json: PostgreSQL's and pgvector's versions, the extensions installed, the server settings that decide behaviour (each with its default and who set it), the pooler mode, and whether a direct connection is configured (never the connection string).
- settings.json: every ReceiptDB setting by its class (as configured; a URL's scheme, host and port only; or only whether it is set), where its value came from, and the names (never the values) of RECEIPTDB_ variables that ReceiptDB doesn't read.
- ledgers.json: per ledger (the default schema, and with Enterprise the control schema and each tenant), its schema's components (the version, the version this release expects, whether its DDL is current, which release applied it and when), its readiness, its search index's state, and its queues' counts and ages. With sealed vectors and a separate key store, only the server's bundle sees whether a ledger's vectors are checked against the key store (`checking`); `receipt support-bundle` can't and says `sealed`, so ask `GET /v1/tenants/{name}/ready` for a tenant whose searches answer 503.
- errors.json: this process's last 200 warnings and errors: the time, the level, the logger, ReceiptDB's message template with only its numbers kept, the request ID and route, and an exception's type and code location; never a message's values, an exception's message or another library's message.

What it never holds: a record's content or metadata, a source's URI, a subject's identifier or its hash, a question or an answer, a user's name, an API key, a token, a password, a secret, a licence key, a connection string, a URL's path, query or user part, an exception's message, or another library's log message.

What it does hold, in clear, because the operator named them: the host name, tenant names, schema names, connector names, import prefixes, export sink names, embedding model names, file paths in settings, and the settings shown as configured.

The process's ring of errors is its own: with several workers or replicas, take a bundle from each (each request is answered by one worker; repeat it until each process ID has answered), or `receipt support-bundle` for the settings and the database. A bundle made by `receipt support-bundle` holds the CLI's own errors, not the server's.
