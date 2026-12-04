# Runbooks

One page per failure an operator can meet, each in the same order: what it means, what is at risk, how to confirm it
(each command with what it prints), the fix, what not to do, and when to call us. Every Community alert in the Helm
chart links its page (`runbook_url`; `prometheusRule.runbookBaseUrl` points the links at a mirror). Each page's
commands and output are checked by a drill that makes the failure for real (`tests/runbooks/test_drills.py`); its
footer says when it was walked through. Enterprise's pages (its connectors, the authorization watcher, the live
recheck, the chain, the key store, Vault and a licence in grace) come with Enterprise 1.0.0.

## By alert

| Alert | Page |
|---|---|
| `ReceiptDBWebhookLagging`, `ReceiptDBWebhookDeadLetters`, `ReceiptDBWebhookDelivererDown` | [webhooks](webhooks.md) |
| `ReceiptDBErasureNotApplied`, `ReceiptDBAnswerSpansLagging` | [answer-spans](answer-spans.md) |
| `ReceiptDBOneTrustPollOverdue` | [onetrust](onetrust.md) |
| `ReceiptDBTenantNotReady` | [tenant-not-ready](tenant-not-ready.md) |
| `ReceiptDBPiiCandidatesWaiting` | [pii-candidates](pii-candidates.md) |
| `ReceiptDBImportOverdue` | [imports](imports.md) |
| `ReceiptDBScannerHolds` | [quarantine](quarantine.md) |
| `ReceiptDBDsrDue`, `ReceiptDBDsrUnreported` | [dsr-deferred](dsr-deferred.md) |
| `ReceiptDBRederiveBacklog` | [rederive](rederive.md) |
| `ReceiptDBCommitsWaitingForStandby`, `ReceiptDBDirectDsnMismatch`, `ReceiptDBSynchronousReplicationLost`, `ReceiptDBDatabaseNewIncarnation`, `ReceiptDBMetricsSampleStale` | [database-failover](database-failover.md) |

## By symptom

What you saw, as ReceiptDB writes it:

| You saw | Page |
|---|---|
| `the upgrade stopped:`, an API pod in `Init:Error`, `helm upgrade --wait` timing out | [failed-migration](failed-migration.md) |
| `commits are waiting for a synchronous standby`, `synchronous replication stopped`, `RECEIPTDB_DIRECT_DSN reaches a different database`, `RECEIPTDB_DIRECT_DSN fails while RECEIPTDB_DSN answers`, `is a new incarnation`, `sampling operational metrics failed` | [database-failover](database-failover.md) |
| `the database is read-only`, `session is read-only`, `/ready` 503 on every replica | [read-only-database](read-only-database.md) |
| `goes through a transaction-mode pooler`, `RECEIPTDB_POOLER=transaction needs RECEIPTDB_DIRECT_DSN` | [transaction-pooler](transaction-pooler.md) |
| `CascadeTimeout`, `exceeded the cascade ceiling`, `CascadeContention`, `CascadeBusy`, `waiting for a cascade slot`, `Busy`, `waited too long for a lock`, `records changed so far` | [cascade](cascade.md) |
| `building the search index in schema … failed`, `building the … index failed`, `the … index is missing and needed` | [search-index](search-index.md) |
| `kept N records under legal hold`, `receipt hold list` | [legal-holds](legal-holds.md) |
| `N records held (…)` in `receipt dsr pending`, `erased at the next receipt retention`, `not yet reported` | [dsr-deferred](dsr-deferred.md) |
| `quarantined:` in `receipt status`, `status_reason` starting `quarantine:` | [quarantine](quarantine.md) |
| `refusals, last HTTP` in `receipt webhook dead-letters` | [webhooks](webhooks.md) |
| `refused deleting the traces of` in `receipt verify-erasure` | [answer-spans](answer-spans.md) |
| `OneTrust refused ReceiptDB's client` | [onetrust](onetrust.md) |
| `preparing the ledger in schema … failed` | [tenant-not-ready](tenant-not-ready.md) |
| `prune refused:` from `receipt import` | [imports](imports.md) |
| `proposed` in `receipt pii candidates` | [pii-candidates](pii-candidates.md) |
| `rederive_pending` above 0 in `GET /v1/status` | [rederive](rederive.md) |

Backup and restore has its own procedure in [ops/backup-restore.md](../ops/backup-restore.md).
