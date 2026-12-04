# The database failed over, or its standby is gone

Five alerts: `ReceiptDBCommitsWaitingForStandby` (critical: writes are blocked), `ReceiptDBDirectDsnMismatch`
(critical: delivery and background work stopped or run against another database), `ReceiptDBSynchronousReplicationLost`
(warning: a failover now can lose writes), `ReceiptDBDatabaseNewIncarnation` (info: the database restarted, failed
over or was restored) and `ReceiptDBMetricsSampleStale` (warning: the metrics sampler, on the direct DSN, can't
refresh). Found by its symptoms too: the log lines `commits are waiting for a synchronous standby`,
`synchronous replication stopped`, `RECEIPTDB_DIRECT_DSN reaches a different database` or `RECEIPTDB_DIRECT_DSN fails
while RECEIPTDB_DSN answers`, and `is a new incarnation`.

## What it means

Synchronous replication is the supported HA configuration ([postgres.md](../ops/postgres.md#high-availability)): a
commit returns once a standby has it, so a failover loses no write that returned. Each server process watches the
database every 15 seconds on a connection of its own, and each alert is one thing it saw:

- **Commits waiting for a standby.** `synchronous_standby_names` is set and no standby confirms (Patroni's strict
  mode or CloudNativePG's `dataDurability: required`, with the standby drained, partitioned or failed). Every commit
  waits for one, without a time limit. The server keeps a share of its connections for reads, so searches, reads and
  `/ready` go on answering; writes, and a change feed poll (`GET /v1/events`), wait, then answer 503 with
  `Retry-After`.
- **Synchronous replication lost.** No standby confirms commits now and they don't wait either: Patroni outside strict
  mode dropped to asynchronous while its standby is away, or the settings changed. Writes go on, unprotected.
- **The direct DSN doesn't follow.** Behind a transaction pooler, `RECEIPTDB_DIRECT_DSN` names the database a second
  way. After a failover it still names the old primary (now a standby, or gone), or after a restore the old database,
  while the pooler followed: requests look healthy, but what uses the direct connection fails or reaches the wrong
  database.
- **A stale metrics sample.** Each process samples its operational gauges on a direct connection of its own every
  10 s while scraped, and a scrape serves the last sample; over 4 minutes behind
  (`receiptdb_metrics_sample_overdue_seconds`), the samples fail (the log line
  `sampling operational metrics failed` says why: most often the direct DSN, as above) or one hangs on a lock.
- **A new incarnation.** The database's unlogged tables were emptied: a crash restart, a failover or a physical
  restore. The server rebuilds sealed search copies and forks the change feed by itself
  ([after a crash, failover or restore](../ops/postgres.md#after-a-crash-failover-or-restore)).

## What is at risk

- Commits waiting: **every write** (sources, records, retractions, erasures) waits, then is refused, until a standby
  confirms. Nothing is lost: what the database committed is kept, and a refused request is safe to retry.
- Replication lost: a failover in this state can lose writes that returned, a retraction or an erasure included, and
  nothing brings them back.
- Direct DSN mismatch: webhook delivery, the SIEM, lineage and answer-span exports, index builds and sealed-vector
  rebuilds stop, or run against another database (after a restore: one database's events delivered while another
  is served); a pod that restarts fails its schema setup.
- A stale sample: the lag and queue gauges hold their old values, so the alerts on them can't fire while it lasts.
- A new incarnation: after a failover, the three above; after a restore, the erasures since the backup's point.

## Confirm

What the server sees, from any machine with the deployment's settings:

<!-- drill: confirm -->
```console
$ receipt config check
…
Database
  dsn                                      postgresql://receipt:***@pgbouncer.internal:6432/receipt
…
  replication                              no streaming standby (a single node, or HA at the storage level); synchronous_commit on
…
  pooling                                  transaction (RECEIPTDB_DIRECT_DSN gives sessions of their own)
  direct                                   a different database from RECEIPTDB_DSN
…
error: RECEIPTDB_DIRECT_DSN reaches a different database from RECEIPTDB_DSN (incarnation 7fc01e3f-772a-487f-b22c-deaf04d482f3 through it, 875a4b98-3e64-4c61-afee-7daaf8a3f442 through RECEIPTDB_DSN): after a failover or a restore it must be repointed with the pooler, or webhook delivery, the exports, index builds and schema setup run against the wrong database. Name the primary the way the pooler follows it: the HA manager's primary service, or every node with target_session_attrs=read-write (docs/ops/postgres.md#connection-poolers)
1 error: fix it before starting the server
```

Its `replication` line says whether a standby confirms each commit (`synchronous: 1 of 1 streaming standby confirms
each commit`). On the primary, the commits waiting and the standbys (`sync_state` needs `pg_monitor`):

<!-- drill: manual -->
```console
$ psql "$RECEIPTDB_DIRECT_DSN" -c "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'"
$ psql "$RECEIPTDB_DIRECT_DSN" -c "SELECT application_name, state, sync_state FROM pg_stat_replication"
$ patronictl list          # Patroni: the members, the leader, which one is the synchronous standby
$ kubectl cnpg status <cluster>   # CloudNativePG: the same
```

## Fix

**Commits waiting.** Bring a standby back (uncordon the node, end the partition, let the HA manager rebuild the
replica). The waiting writes commit and return as soon as one confirms. If the standby can't come back soon and writes
must go on, accept the risk explicitly: let the HA manager drop to asynchronous (Patroni: `synchronous_mode_strict:
false`; CloudNativePG: `dataDurability: preferred`), then raise it again once the standby is back.

**Replication lost.** Bring the standby back; the HA manager makes it synchronous again, and the server logs
`synchronous replication is back`. Until then, avoid planned switchovers.

**Direct DSN.** Point `RECEIPTDB_DIRECT_DSN` at the primary the way your pooler finds it, so a failover moves both:
the HA manager's read-write service (CloudNativePG's `<cluster>-rw`, Patroni's VIP or its primary service), or every
node in one DSN (`host=db-a,db-b`; libpq picks the writable one). After a restore, point it at the restored database.
Update the Secret (`RECEIPTDB_DIRECT_DSN=postgresql://receipt:…@db-rw.internal:5432/receipt`, say) and restart
the pods (`kubectl rollout restart deployment/<release>-receiptdb`).

Cleared when the check finds the same database:

<!-- drill: cleared -->
```console
$ receipt config check
…
Database
…
  direct                                   the same database as RECEIPTDB_DSN
…
ok: every setting parses and the combinations work together
```

**Stale sample.** Fix what the log line `sampling operational metrics failed` names (a direct DSN that doesn't
follow: above). A sample that hangs shows in `pg_stat_activity` with `application_name` `receiptdb-metrics-sampler`
and its `wait_event`: end what holds the lock it waits on. The age falls back under 10 s at the next sample, and the alert clears with it.

**After a failover**, whatever woke you: check each of the above (a standby confirms, the direct DSN followed) and
`GET /v1/status`. Requests in flight during it answered 503 and are safe to retry; the server reconnected by itself.
**After a restore**, replay the erasures since the backup's point before traffic
([backup-restore.md](../ops/backup-restore.md#backups-and-erasure)).

## Don't

- **Don't set `synchronous_commit` to `local` or `off`** to unblock writes: commits then return before any standby
  has them, everywhere, for good, and the next failover can lose them.
- **Don't promote a standby by hand** while the HA manager runs: two primaries take writes, and one side's are lost.
- **Don't point the direct DSN at a single host name** that a failover doesn't move.

## When to call us

When commits wait while a standby reports `sync` in `pg_stat_replication`, the direct DSN mismatch stays after both
DSNs name the same primary, or the server keeps logging new incarnations without a restart. Send
`receipt support-bundle --out bundle.tar.gz` (it records the replication counts, never a connection string).

---
**Verified by** `tests/runbooks/test_drills.py::test_database_failover`, walked through on 2026-11-30 at commit 526e83e9.
