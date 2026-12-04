# Numbered migrations

`schema.sql` is the idempotent baseline, frozen at its 0.4 shape (schema version 1). Every change
after 0.4 is a numbered migration here: `0002_short_name.sql`, `0003_...`, each run once, in order, after
the baseline, each in its own transaction, under the schema lock held for the whole run (`receiptdb/migrate.py`,
`receipt migrate`). The version each reaches is recorded per schema in `schema_versions` as it commits, so a failed or
interrupted upgrade keeps the migrations before it and the next run continues from there; an older ReceiptDB
refuses a newer database.

- A start against an up-to-date schema runs one query and no DDL. The baseline and the migrations
  run only when the recorded fingerprint differs (a new release), or on `init_schema(skip_if_current=False)`.
- The baseline runs before the migrations, on every kind of database, so a migration may assume the
  0.4 shape exists and must add anything newer itself (a new column goes in a migration, not in
  `schema.sql`).
- A migration's locks last as long as that migration: keep one long rewrite or scan apart from other DDL on the
  same table, and never assume that a later migration runs in the same transaction.
- Each step waits at most `LOCK_TRY` (2 s) for a lock, then rolls back and tries again, so a migration must be safe
  to run again from its start (it is a transaction; keep it free of side effects outside the database).
- That bound counts every lock the step waits for, a row's as well as a table's: a migration that rewrites rows and
  meets one another transaction holds loses its work and starts again, as often as that recurs. So a rewrite takes
  the table lock it needs first, `LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE` (the budget is spent there, before any
  work; the rewrite held writers off anyway), and then `SET LOCAL lock_timeout = 0` to wait for the rows a
  `SELECT ... FOR UPDATE` may still hold. A rewrite too long to hold writers off for goes in a command that works in
  batches instead (`receipt answers claim-askers`'s shape). Migrations 0012 and 0018 predate the rule.
- Write a migration so it is safe under load where possible (`CREATE INDEX CONCURRENTLY` can't run
  in the transaction; add constraints `NOT VALID` then validate) and say in `docs/ops/upgrading.md` what
  it locks and for how long.
- A migration that drops an index or column also removes that statement from the baseline: the
  baseline runs again before every later migration, so a `CREATE ... IF NOT EXISTS` it kept would
  recreate what the migration dropped. The baseline may lose statements this way; it never gains any.
- Enterprise components follow the same rules with their own folders, `receiptdb_ee/migrations/<component>/`
  (`ee/receiptdb_ee/migrations/README.md`), recorded as `ee.<component>` in the same `schema_versions` table.
- The ledger's staging temp tables carry the schema version in their names (`_stage_labels_17`): a pooled backend
  keeps temp tables across clients, so in a rolling upgrade the other release's would otherwise be met under the
  same name, a column fewer or more. A column added to a table needs no change to them.
- A column added to a table listed in `receiptdb/columns.py` (`records`, `events`, `status_history`, ...) is added
  to its list there in the same change: those statements name their columns, never `*`, because a prepared `SELECT *`
  fails on the release before's warm connections once the table gains a column (finding GK-1).
  `tests/test_rolling_upgrade.py` compares each list with the schema. Enterprise's are `receiptdb_ee/columns.py`.
- Never edit or renumber a migration after a release; add a new one. (From 1.0.0. Before it, nothing is owed to
  0.x installs, and an edit that makes a migration right is noted in the CHANGELOG as a fingerprint change:
  0007's `quote_ident`.) Add a test for it in
  `tests/test_migrate.py`, and if it changes what older data looks like, extend
  `tests/test_upgrade_from_release.py`.
