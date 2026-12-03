# Running syncs safely

For whoever operates the connectors: rate limits and outages, the limits on retraction, locks and names,
credentials, each sync's outcome and exit status, monitoring, stuck passes, and decommissioning a connector.


- **Rate limits and outages.** Every connector's requests are retried on 429, on 500 and 502 to 504, on Drive's 403
  `rateLimitExceeded` and `userRateLimitExceeded`, and on a dropped connection: up to five times, after the source's
  `Retry-After` (seconds or a date) when it sends one, else after 1, 2, 4, 8 and 16 seconds, each wait at most 60.
  A document whose permissions or labels still can't be read is skipped this sync and tried again next time; it is
  never read as deleted.
- **An incomplete listing retracts nothing.** When Drive says its search was incomplete (`incompleteSearch`), a Drive
  folder, SharePoint's delta enumeration or a Slack channel can't be read, or the listing fails partway, the documents the sync did read
  are synced (permission changes included) and none of the documents missing from the listing is retracted. The report
  says why (`incomplete`) and how many retractions it held back (`refused`). A batch of documents the database refuses
  to write ends the full sync the same way, the error named, and the next pass writes the batch. Between full syncs, a
  folder moved into the scope whose listing fails is reported in `skipped` (the pass `partial`) and listed again by the
  next pass.
- **A limit on retractions.** A sync retracts nothing when more than `--retract-limit` (default 0.25, a quarter) of the
  connector's documents are gone from the listing: a listing cut short (a service account removed from a shared drive,
  a query that matches less than it did) looks the same as a mass deletion, and every retraction flags the answers built
  on it. The report says how many were gone (`retract_refused`). If they were deleted, sync once with `--retract-limit
  1`. A small source reaches the limit with one deletion (one of three documents is a third): pass `--retract-limit` to
  suit it.
- **A document comes back.** If a sync retracted a document because the listing no longer had it and it is back at
  the source, the next sync ingests it again as a new version (`returned` in the report). A source retracted in
  ReceiptDB itself (`receipt retract`) stays retracted while it is unchanged at the source; once it is edited there,
  the next sync ingests the edit as a new version. To keep a document out for good, remove it at the source or from
  the connector's target.
- **One sync at a time.** A sync takes a lock for its connector and schema (a Postgres session advisory lock, released
  when it ends or its process dies); a second one started meanwhile stops at once with "another sync of this connector
  is running". Overlapping schedules are safe.
- **One name per scheduled sync.** A connector's name keys its sync state, its lock and its status row. Drive's is
  `gdrive` and Slack's `slack` whatever their target (a directory, a SharePoint drive and a Confluence space name
  theirs: `fs:<directory>`, `sharepoint:<drive>`, `confluence:<space>`), so two scheduled syncs of one connector type
  with different targets each need their own `--name`; sharing one, each would see the other's documents as gone.
- **Credentials that change.** The connector settings can be read from files (`GOOGLE_ACCESS_TOKEN_FILE`,
  `GRAPH_ACCESS_TOKEN_FILE`, `SHAREPOINT_ACCESS_TOKEN_FILE`, `SLACK_BOT_TOKEN_FILE`, `CONFLUENCE_API_TOKEN_FILE`; [configuration.md](../../configuration.md)),
  and a sync reads the file again whenever the source answers 401 (Slack: whenever it says the token is invalid,
  revoked or expired, which it answers with 200), so a token that a sidecar, Vault Agent or a CSI driver rewrites
  reaches a running sync without a restart. In Python, pass a function as the token (`access_token=`, `bot_token=`,
  `api_token=`): it is called at the first request and again then (the token-refresh hook).
- **Outcomes.** Each sync ends `ok` (a complete listing, every document synced, every retraction made), `partial` (the
  same, but some documents failed: they are retried next sync), `incomplete` (the listing was cut short, so nothing was
  retracted, a retraction failed, or the full sync is behind and waiting to be tried again), `refused` (more documents
  gone than `--retract-limit` allows) or `failed` (an error stopped it, or a full sync's every document failed and none
  was found unchanged: the embedding service down, the tenant over its quota, GetObject denied with ListBucket allowed,
  a file type the image can't read). `ok` and `partial` count as a successful sync. Documents failing beside others
  that synced keep a sync `partial`, so one bad document in a quiet source doesn't page within three intervals;
  `ReceiptDBConnectorSyncErrors` alerts when every sync for `prometheusRule.connectorErrorsFor` (6h) has had some fail.
- **Exit status.** `receipt-ee sync` exits 3 when retractions were refused, the one outcome a person must act on (check
  the source, then sync once with `--retract-limit 1` if the documents were deleted), 1 on an error, and 0 otherwise:
  a partial, incomplete or every-document-failed sync is retried by the next scheduled one, and the report, `--json` (`outcome`),
  `/v1/status` and the metrics say what it held back. A Kubernetes Job's retries would only repeat it.
- **Monitoring.** Each sync's outcome and counts are kept per connector in `ee_sync_status` (counts and reasons, never
  a document's URI; a reason's URLs are cut to their host). `GET /v1/status` reports them under
  `queues.connectors.<connector>`, and `/metrics` has the connector metrics, by tenant and connector: each field and
  each metric is in [the reference](reference.md#status-fields). The Helm chart's PrometheusRule (its full list of
  alerts: [ops/monitoring.md](../../ops/monitoring.md#monitoring-and-safe-defaults)) alerts (`ReceiptDBConnectorSyncOverdue`) when a connector
  hasn't been kept current for `prometheusRule.connectorMissedIntervals` (3) of its intervals;
  `receiptdb_connector_last_sync_ok` is 1 only for `ok`, and `_last_sync_items{kind="errors"}` counts a sync's failed
  documents (`ReceiptDBConnectorSyncErrors` when it stays above 0 for `connectorErrorsFor`); for a change feed,
  `ReceiptDBConnectorDirtyStuck`. A watcher's interval is its `--poll`, so the overdue alert fires after about eight minutes
  without the clock advancing at the default (three polls, then the rule's `for: 5m`): a pass that ends `ok` or
  `partial` with nothing parked advances it, as does a full sync's interleaved pass. On the chart, run a connector with a feed as a `connectors:` entry, e.g.
  `{name: drive-eng, args: [receipt-ee, sync, gdrive, --folder-ids, "<folderId>", --name, drive-eng]}`, and schedule
  the others as `jobs:` entries, e.g. `{name: sync-confluence-eng, schedule: "*/15 * * * *", args: [receipt-ee, sync,
  confluence, "<spaceId>", --space-principal, group:eng, --name, confluence-eng, --interval, "900"]}`.
- **A stuck pass is restarted.** A watcher (`--watch --alive-file PATH`) touches the file at each document listed,
  batch written and change applied, and every 30 seconds while it waits; the chart's `connectors:` entries pass
  `/tmp/receiptdb-alive` and a liveness probe that restarts the pod once the file is older than the entry's
  `livenessSeconds` (default 900): a source call, an embedding model or a statement that hangs holds the pass no
  longer than that, and its marked items stay for the next process, as after a SIGTERM. The sync's connection has
  `statement_timeout` 300 s and `lock_timeout` 30 s (`RECEIPTDB_STATEMENT_TIMEOUT` and `RECEIPTDB_LOCK_TIMEOUT`
  override both): a statement over them fails its document, retried next pass. Its relabels and retractions have the
  API's cascade ceiling, `RECEIPTDB_CASCADE_TIMEOUT` (600 s): a document whose cascade
  outlasts it fails each pass (`ReceiptDBConnectorSyncErrors`), so a source whose documents carry very large
  derivation graphs raises it in the chart's `jobEnv` (`{RECEIPTDB_CASCADE_TIMEOUT: "…"}`), which every connector,
  job and watcher takes and the API doesn't; a `connectors:` entry has no environment of its own.
- **Decommissioning a connector.** Stop it first (delete its `connectors:` or `jobs:` entry), then
  `receipt-ee connectors forget <name> --retract`: under the connector's lock (refused while a pass runs), every
  document it synced that is still live is retracted (each flags the answers built on it), except one another
  connector syncs too (the same URI in its live sync state), which is left and named with that connector; then its
  status, cursor, marked items, folders, live sync state and recheck row are deleted, so no alert, recheck or reader
  outlives it; it prints the counts. The sync state of what it retracted stays, marked retracted with its readers
  and labels cleared, as after any retraction: a sync under the same name later brings back each document the
  source still has, as a new version (the retracted one stays retracted, its answers flagged); without that row the
  document could never be synced again, since a retracted URI's content isn't re-ingested. Without `--retract`, a
  connector with live documents no other connector syncs isn't forgotten and their count is shown. A retraction that
  fails keeps everything for the next run. **To narrow a connector**, change its target (an object
  store's `--prefix`) under the same `--name`: the next full sync finds the documents outside it gone and retracts them
  within `--retract-limit` (pass `--retract-limit 1` once if they are more). A new `--name` (the default is the target,
  so a new prefix without `--name` is a new connector) leaves the old connector's documents with their last readers
  until it is forgotten: sync the new connector first, then forget the old one, which leaves what the new one
  carries and retracts the rest (forgotten first, the old one would retract them, and a new connector can't bring a
  retracted document back).
