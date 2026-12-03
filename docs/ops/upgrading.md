# Upgrading

For operators moving a deployment to a new release: backing up, `receipt migrate`, what happens to the database,
the rolling-upgrade window, and what a release asks of you.

Releases are `vX.Y.Z` tags, on PyPI and as images; 1.0.0 is the first supported release, preceded by release candidates
([releases.md](../releases.md)). Read the release's section of [CHANGELOG.md](../../CHANGELOG.md) first: from
1.0.0 a minor release adds and deprecates but doesn't break a stable thing ([versioning](../versioning.md)), and a
release that asks something of an operator has its own section under [release notes for operators](#release-notes-for-operators)
at the end of this page. No supported release has one yet: 1.0.0 is the first.

The procedure, for every release:

1. **Back up the database** (`pg_dump --no-unlogged-table-data`, or your managed service's snapshot): going back is a
   restore ([rolling back](#rolling-back)).
2. **Install the new release** (below), ReceiptDB and ReceiptDB Enterprise at the same version.
3. **Run `receipt migrate`** with the new release before starting it; the Helm chart does this in each API pod's init
   container ([what happens to your database](#what-happens-to-your-database)).
4. **Roll the API replicas**, new ones first, then stop the old ones ([the rolling-upgrade window](#the-rolling-upgrade-window)).
5. **Do what the release's section asks**, if it has one ([release notes for operators](#release-notes-for-operators)), and check `GET /v1/status` (`schema_version`, and the queues).

**Upgrade one minor release at a time.** To go from 1.0 to 1.2, upgrade to the latest 1.1 first and then to 1.2, each
with the procedure above ([skipping releases](#skipping-releases)). Within a minor release, go straight to its latest
patch.

## Quick-start kit (Docker)

```bash
cd deploy/quickstart
docker compose exec -T postgres pg_dump --no-unlogged-table-data -U receipt receipt > backup-$(date +%F).sql  # first
sed -i.bak 's/^RECEIPTDB_VERSION=.*/RECEIPTDB_VERSION=X.Y.Z/' .env
docker compose pull && docker compose up -d --wait
curl -s http://127.0.0.1:8321/health                                              # shows the new version
```

## Python package

```bash
pip install -U "receiptdb[live,server,client,pdf,office]==X.Y.Z"
```

If you use ReceiptDB Enterprise, upgrade it to the same version.

## What happens to your database

- **`receipt migrate` upgrades the schema, and so does every start.** Run `receipt migrate` with the new release
  before starting it (the Helm chart does, in each API pod's `migrate` init container): it runs what the server's start
  would and reports each migration as it ends, with how long it took (`--json` for scripts), and the one-time
  conversion to keyed hashes when `RECEIPTDB_SUBJECT_SECRET` is new. With
  Enterprise licensed it upgrades the control schema (tenants, keys, usage) and every tenant's schema too, and with
  crypto-shredding it converts the stored hashes under the secret derived from the master key, so the init container
  needs the master key the API pods have. A start finds the schema current in one query and takes no locks; without
  `receipt migrate` first, the server, the Python stores and the commands that create a ledger (`receipt ingest`,
  `import`, `embed-model set`, `hashes upgrade`, `receipt mcp`, `receipt-ee sync`) upgrade it themselves the same way
  (the other CLI commands expect it done); `receipt-ee sync`, a watcher's start and each reconnection included, also
  installs the licensed Enterprise components in its schema, and for a tenant's those of the control schema its passes
  read, so a watcher that rolls before the API pods' init container has reached its tenant migrates them rather than
  failing its passes. Where tenants exist, these commands create only the deployment's schema (`RECEIPTDB_SCHEMA`) or a
  tenant's, never one that doesn't exist yet under another name. This is the one list of them.
- **Each migration runs in its own transaction** and records the version it reached as it commits, under a lock held
  for the whole run, so replicas starting together take turns: the one waiting logs whose lock it waits for (the
  backend's process ID, application and address) every 30 seconds. A migration's locks are held only while it runs,
  never through the ones after it.
- **A migration never waits for a lock for more than two seconds with the table's traffic queued behind it.** A step
  that needs a table's exclusive lock (an `ALTER TABLE`, which the baseline runs even when there is nothing to add, or
  a `CREATE INDEX`'s SHARE lock) queues behind any transaction using the table, and every read and write that comes
  after it queues behind the step. So each step waits at most 2 s for any lock; then it rolls back, the queued traffic
  runs, and it tries again after a pause (half a second, doubling to ten), logging the session it waited for: its
  process ID, application, state, the lock it holds and how long its transaction has been open. An upgrade behind a
  long transaction or an idle one therefore waits for it, saying so; until that session ends (end it to let the
  upgrade through), each try costs the table's traffic up to 2 s. The bound is on the wait, not the hold: once a step
  has its lock it keeps it to its end, and a release's section says what its migrations hold on a large ledger (an
  index build holds writes to its table while it scans it; a rewrite holds the rows it rewrites). The
  2 s count a row's lock too, so a migration that rewrites rows takes its table's lock first and then waits for rows
  as long as it must, instead of losing its work to a row another transaction holds. Postgres cancels an ordinary autovacuum in the way after `deadlock_timeout` (1 s by default). A migration that fails is rolled back and the ones before it are kept: the schema
  stays at the last version reached (the release before goes on serving against it, as in the rolling-upgrade window),
  the new release refuses to start, and running `receipt migrate` again (or starting again) continues from the first
  migration not done. The same holds for a process killed in the middle, so a slow upgrade makes progress across
  restarts instead of starting over. The old release's running replicas go on serving through it, but one that restarts doesn't: as soon
  as the first migration commits, the recorded version is newer than the old release supports and it refuses to
  start (`SchemaTooNewError`). Keep the old pods up until the upgrade is through: no node drains, and liveness probes
  that don't restart them meanwhile.
- **The startup probe doesn't time the migrations in the Helm chart.** They run in the init container, which no probe
  watches; the rollout waits for them, so allow for the longest in `helm upgrade --timeout` and the Deployment's
  `progressDeadlineSeconds`. The search index Job the chart starts at each upgrade isn't waited for: a long index
  build doesn't count against the timeout ([helm.md](helm.md)). Elsewhere (`migrate.initContainer: false`, your own manifests), run `receipt migrate` as a
  step before the rollout: a start that upgrades the schema itself runs under the startup probe (ten minutes in the
  chart), and a migration longer than that is killed and starts again with the next pod.
- **A start compares the recorded schema with the code's in one query**: the database's recorded schema version and
  fingerprint against the code's, and only when they differ does it apply the baseline and then each numbered migration
  the database hasn't seen (`receiptdb/migrations/`), each in its own transaction, under a lock. Roll API replicas one
  at a time, except where a release's section says it can't run beside the one before it. Take a backup before
  upgrading: going back is a restore.
- **Tenants (Enterprise) are upgraded by `receipt migrate` and at the server's start, whatever the licence includes**,
  and a tenant's schema is also upgraded when something opens it with `init_schema()`
  (`Ledger.connect(schema=<the tenant's schema>).init_schema()`; `receipt index build --all-tenants` doesn't upgrade one).
- **The schema version is recorded.** `GET /v1/status` shows it as `schema_version` (36 in 1.0), and `receipt migrate`
  reports the version it reached.
- **Downgrading isn't supported.** An older ReceiptDB refuses to start against a newer schema
  (`SchemaTooNewError`). To go back, restore the backup you took before upgrading.
- **What an upgrade locks.** A release's section says what its migrations do to a large ledger; how an upgrade
  behaves at scale is in [benchmarks](../benchmarks.md#upgrading).

## The rolling-upgrade window

An older release refuses to start against a newer schema, but the replicas already running when the first new one
migrates the database go on serving until they are replaced. Until the last of them stops, both releases' code runs
against the new schema. A release's section says what the older code does in that window and what to do once it
closes. Keep the window short: start the new replicas, then stop the old ones.

### Skipping releases

The window is tested between a release and the one before it: the older code serving against the next minor
release's schema. It is not tested across two minor releases (1.0 code against 1.2's schema), so don't roll across
them: upgrade to each minor release in turn, the latest patch of each, and let each rollout finish before the next.
`receipt migrate` itself can cross several releases at once (it applies every migration the database hasn't seen); what
isn't covered is old code serving in between. If you must jump, close the window instead of rolling: stop every
replica of the old release first, then run `receipt migrate` and start the new one, accepting the outage.

A release whose section says it can't run beside the one before it is upgraded the same way. With the Helm chart,
which always rolls (`RollingUpdate`, no replica unavailable), scale the Deployment to zero first
(`kubectl scale deployment <release>-receiptdb --replicas=0`; the name is the release's alone when it contains
`receiptdb`), then `helm upgrade`: the new pods' init container
migrates and they start with no old replica beside them.

## Rolling back

There is no downgrade: an older release refuses a newer schema. Once the new release's first migration has committed,
the release you had refuses to start against the database (`SchemaTooNewError`), and its `receipt migrate` exits 1
with `this database's core schema is version N, newer than this ReceiptDB (X.Y.Z) supports (version M); upgrade
ReceiptDB instead of downgrading`. Going back is a restore of the backup taken in step 1, with the release you had.

What a rollback loses: everything written after the backup. Receipts issued before the backup still verify against
the restored database; a receipt issued after it fails `receipt verify-receipt` (`no answer with this ID is in this
ledger`). An erasure made after the backup is undone by the restore until you replay it (step 4 below), and so is
every other retraction, supersession or label change since. Keep the window between the backup and the upgrade short,
and keep the certificate of every erasure made after the backup.

1. **Stop every replica of the new release**, and its watchers and scheduled jobs (`receipt retention`). Nothing may
   write to the database while you restore it.
2. **Restore the backup into an empty database.** With a dump, drop and recreate the database and load the dump into
   it; with a managed service's snapshot, restore the snapshot and point `RECEIPTDB_DSN` at the restored instance.
3. **Start the release you had**, at the version you upgraded from (ReceiptDB and ReceiptDB Enterprise both). It
   starts against the restored schema as it did before the upgrade; check that `GET /v1/status` shows the old
   `schema_version`.
4. **Replay the erasures made since the backup, before the API takes traffic** ([backups and
   restore](backup-restore.md#backups-and-erasure), step 4): place again the holds placed since, then run `receipt
   erase --replay` on each certificate, `--dry-run` first, and check each with `receipt verify-erasure`. A certificate
   that lists only sources is refused until you confirm it is this ledger's with `--this-ledger`.
5. **Check the change feed forked**, if a consumer reads it: a dump made with `--no-unlogged-table-data`, a
   snapshot, or a copy of a stopped data directory forks it by itself at the first write or feed read (`feed_fork` in
   `GET /v1/events`), so event IDs continue far past those handed out after the backup. A dump that carried the
   unlogged tables does too when it is loaded into another PostgreSQL server than the one it was taken from; loaded
   back into that server while it kept running, it doesn't: run `receipt feed fork` for each ledger before the API
   serves ([the change feed after a
   restore](backup-restore.md#the-change-feed-after-a-restore)).

To upgrade again later, start from step 1 of the procedure above, with a new backup: the restored database upgrades as
it did the first time.

On the quick-start kit, with `X.Y.Z` the release you had and the dump taken before the upgrade:

```bash
cd deploy/quickstart
docker compose stop api
docker compose exec -T postgres dropdb -U receipt receipt
docker compose exec -T postgres createdb -U receipt receipt
docker compose exec -T postgres psql -q -U receipt -d receipt -v ON_ERROR_STOP=1 < backup-YYYY-MM-DD.sql
sed -i.bak 's/^RECEIPTDB_VERSION=.*/RECEIPTDB_VERSION=X.Y.Z/' .env
docker compose up -d --wait
docker compose cp certificates api:/tmp/certificates                               # erasures since the backup
docker compose exec api sh -c 'receipt erase --replay /tmp/certificates/*.json --dry-run'
docker compose exec api sh -c 'receipt erase --replay /tmp/certificates/*.json'
```

The procedure is drilled on the quick-start kit for each release, from the 1.0 release candidates on: the kit upgraded
from the version before (for the first candidate, an earlier build), with writes, a receipt and an erasure on each
side of the backup, then rolled back as above. After the restore the version before served the database again, the receipt issued before the backup verified, the one
issued after it failed as described, the replayed erasure checked clean with `receipt verify-erasure`, and the
restored database upgraded again.

## Release notes for operators

A release that asks something of an operator, or whose migrations hold a large ledger's tables for longer than the
general procedure implies, has a section here, newest first. No supported release has one yet.

### Coming from a preview (0.5, 0.6)

The private previews before 1.0.0 are not supported releases, and nothing is promised about moving from one
([versioning](../versioning.md)). A preview's database does upgrade to 1.0.0 in place with the procedure above (back
up, then `receipt migrate` with 1.0.0), and a preview then refuses to start against it. Two changes need action:

- **`/metrics` needs its token when the API is authenticated**, and answers 401 without it, so a scraper set up for a
  preview stops collecting and the alerts built on it go quiet. Give the scraper the token in `RECEIPTDB_METRICS_TOKEN`
  ([monitoring](monitoring.md)), or set `RECEIPTDB_METRICS_PUBLIC=1` where a network policy already keeps the endpoint
  private.
- **The quick-start kit's Compose project is `receiptdb-quickstart`**; a preview's kit was `receiptdb`, and its
  containers and its database volume (`receiptdb_pgdata`) keep that name. Add `COMPOSE_PROJECT_NAME=receiptdb` to the
  kit's `.env` before you take 1.0.0's `docker-compose.yml`, and the kit goes on using them; without it,
  `docker compose up` starts a second, empty database, or stops at the ports the first one holds.
