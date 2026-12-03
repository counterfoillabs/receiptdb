# A document's readers from the engine

For deployments whose authorization engine (SpiceDB or OpenFGA) says who may see which document: a connector
takes each document's readers from the engine, and a watcher on the engine's change feed relabels them.


When the engine is also where *who may see which document* lives, a connector can ask it for each document's readers
as it syncs, and a watcher on the engine's change feed relabels the documents a relationship change reaches:

```bash
receipt-ee sync sharepoint <drive id> --name sp-legal --watch --engine-readers 'document:{remote_id}'
receipt-ee authz watch                      # one process per deployment (the chart's authzWatch)
```

- **The document as an engine object.** `--engine-readers '<object type>:{remote_id}'` names each document by the
  connector's own ID (`{uri}` too, for OpenFGA only, whose IDs are free text); `--engine-permission` is the permission
  (SpiceDB) or relation (OpenFGA) a reader holds on it (default `view`). A SpiceDB object ID holds only letters, digits
  and `/_|-=+`: SharePoint's and Drive's item IDs and Confluence's page IDs fit, a filesystem path (`plan.md`) or a Slack
  message's timestamp doesn't. A document the engine can't name is readable by nobody (`restricted:unmapped-object`),
  reported in the sync's `unmapped_objects`, never widened. A document the engine names but grants to nobody (its
  relationships not written yet) is readable by nobody too (`restricted:no-engine-readers`), counted in the sync's
  `engine_no_readers` (the report, `/v1/status`'s `connectors.<name>.last`) and the watcher's log; a full sync or a
  reconcile in which they are a quarter or more of the documents read warns, since a corpus half dark otherwise looks
  like a healthy sync. Every run of the connector passes the flag: a run without it
  is refused while documents hold the engine's readers (it would lift them), and `--engine-readers off` lifts them once,
  on purpose.
- **What is stored.** The groups the engine says may read the document, as `group:id:<object id>` (the principal a user
  holds through the [engine's groups](identity.md#groups-from-spicedb-or-openfga), nested groups included), and the users who may
  read it *other than through those groups*, as `user:<name>` (with `RECEIPTDB_AUTHZ_USER_ID=external_id`, the
  directory's userName for the ID, or `unmatched:user:<id>` until the user is provisioned). So a membership change
  needs no document read again: the caller's side sees it within `RECEIPTDB_AUTHZ_CACHE_SECONDS`. **The edge:** a user
  granted both directly and through a group is carried by the group; leaving it, they lose the direct grant until the
  document is read again (a change on it, or the reconcile). Fail closed.
- **Wildcards, exclusions, caps.** SpiceDB's `*` is everyone unless it names exclusions; OpenFGA's `user:*` is everyone
  only when the model has no `but not` on the document's relation. "Everyone but bob" has no ReceiptDB clause, so such
  a wildcard is dropped (counted `engine_wildcard_excluded`) and only the named readers stay. A result that depends on a
  caveat's context is left out. OpenFGA's ListUsers is capped (`OPENFGA_LIST_USERS_MAX_RESULTS`, 1000) and unsorted, so
  a document with `RECEIPTDB_AUTHZ_LIST_LIMIT` (1000) or more users keeps its groups and loses its users (counted
  `engine_capped`, warned): raise both limits together, or grant wide access through groups.
- **Source and engine, both.** The label holds the source's readers *and* the engine's: a reader must satisfy both,
  the label map's rule. A document the source shares wider than the engine allows stays at the engine's set, and the
  reverse. `--engine-readers-only` replaces the source's readers with the engine's, for a source whose own permissions
  mean nothing (a directory without `.readers.json`, a store the engine alone governs); the label map's clauses still
  apply. The engine's clause is kept apart from the source's on the sync state, so the watcher can relabel either way.
- **The engine down at sync** fails the document as a connector that couldn't read its permissions does: skipped,
  retried next pass, never widened; a new document isn't ingested until the engine answers.
- **The watcher** (`receipt-ee authz watch`, one per deployment; a second idles on its lock) reads SpiceDB's Watch or
  OpenFGA's ReadChanges every `--poll` seconds (default 60), its cursor and marks in the default schema, and applies
  each change in every tenant's schema that holds the object: a change on a document's own relationships relabels it;
  a change on another object (a folder's viewers) relabels the documents the engine says it reaches (LookupResources /
  ListObjects with the userset, asked only for the document types whose permission reads that object's type); a
  membership change marks nothing (the caller's side), unless a document type's
  permission has an exclusion or intersection, when it owes a reconcile of that type's documents. **The feed is read
  for the types the permissions reach**: the document types and the types their usersets and arrows walk in the schema
  or model (folders, groups). SpiceDB's Watch is asked for those alone, so another application's writes on a shared
  engine cost the watcher nothing; OpenFGA's ReadChanges filters by one type only, so the watcher reads the store's
  whole change log and passes the other types' changes over (counted `unrelated`) without a lookup: a dedicated store
  keeps that read small. A schema change that widens what a permission reads owes a reconcile of that document type
  (a change on the new type may have been passed over); a schema that can't be read keeps the last filter.
  `/v1/status` lists the filter under `queues.authz.reach` (null: every type). A pass reads the feed
  until it is quiet, so a burst of changes (an offboarding, a folder re-permissioned) is applied in one pass, not one
  revision a poll. Every `--reconcile-every` (default a day), after a lapse (SpiceDB's cursor past its
  garbage-collection window, OpenFGA's token refused), and at its first start, it reads every document's readers
  again, the feed read and applied through it every poll. Past the licence's grace period the
  watcher exits 1, as the sync's watcher does. **SpiceDB on Postgres needs `track_commit_timestamp=on`**: without it
  SpiceDB serves no Watch, and the watcher exits 1 saying so. **OpenFGA:** set `OPENFGA_CHANGELOG_HORIZON_OFFSET`
  (a change committed late can otherwise fall behind a token already given; the reconcile covers a miss).
- **The bound.** A change on a document's own relationships, or on an object the engine resolves to documents, reaches
  the copy within `--poll` plus the read and relabel (SpiceDB: plus the quiet window that ends a pass, 2 s, or the
  poll when shorter): CI times twenty revocations against SpiceDB and OpenFGA in containers, from the engine's write
  to the relabel's commit (`test_twenty_revocations_are_measured`); with the default 60 s poll, about a minute. A membership change reaches a
  caller within `RECEIPTDB_AUTHZ_CACHE_SECONDS` (10 s). **While a sync of the connector runs** it holds the
  connector's lock, and the watcher doesn't relabel its documents under it: for a connector with a change feed
  (SharePoint, Drive under `--watch`) it hands them to the sync, whose interleaved drain reads the engine again within
  the sync's `--poll`; for one without (a CronJob's pass) they wait for the pass's end. Either way the watcher keeps
  the object marked until the sync ends and reads it once more then (a batch the sync read before the change may be
  written after it); such an object is counted in `queues.authz.waiting_on_sync`, not as stuck. A document a sync is
  adding while its engine relationships change is caught the same way. **A change the feed can't place** reaches the copy only at the
  next reconcile: a schema whose document permission uses an exclusion (`-`, `but not`) or an intersection (`&`, `and`)
  depends on groups no relationship names (the watcher warns at its start, and `/v1/status` lists them under
  `queues.authz.exclusions`), and a lookup the engine refuses or may have cut schedules a reconcile of that document
  type. SpiceDB's LookupResources answers whole, so a folder of any size marks its documents and owes none; OpenFGA's
  ListObjects stops at `OPENFGA_LIST_OBJECTS_MAX_RESULTS` (1000), which `RECEIPTDB_AUTHZ_OBJECTS_LIMIT` mirrors: raise
  both together. OpenFGA also ends a ListObjects at `OPENFGA_LIST_OBJECTS_DEADLINE` (3 s) without saying so, and such
  an answer is read as whole: its documents' bound is the reconcile's. For those, recheck the
  connector (`--recheck behind`, [The live recheck at the source](live-recheck.md)): the recheck asks the engine itself, which evaluates them exactly. A reconcile
  costs two engine calls per document and one per group: about 200,000 calls a day at 100,000 documents.
- **The live recheck** of a connector with `--engine-readers` asks the engine too (a CheckBulkPermissions or BatchCheck
  for the caller's subjects on the document): [The live recheck at the source](live-recheck.md).
- **Monitoring.** `/v1/status` `queues.authz` (the engine, the cursor's age, the poll, the objects still to apply and
  the oldest's age, those waiting for a sync, the lapses, the last reconcile and how long it took, the types the
  feed is read for (`reach`), what in the model the feed can't follow, the changes by kind); `/metrics` `receiptdb_authz_watch_cursor_age_seconds`, `_poll_seconds`,
  `_dirty_objects`, `_dirty_oldest_seconds`, `_lapses`, `_reconcile_seconds`, `_changes_total{kind}` (document, group,
  other, unrelated, reconcile_scheduled) and `_missing{tenant,connector}`; `ReceiptDBAuthzWatchOverdue` (the feed not read for N
  polls), `ReceiptDBAuthzDirtyStuck` (an object failing for N polls) and `ReceiptDBAuthzWatchMissing` (a connector with
  `--engine-readers` and no watcher ever run; the sync warns at its start too). The sync's report counts what the
  engine's answers lost (`engine_capped`, `engine_wildcard_excluded`, `engine_unmatched_users`) and the documents it
  names nobody for (`engine_no_readers`): the watcher's own reads aren't counted there, but its log says how many
  objects a pass or a reconcile found named for nobody.
- **Status.** Built and tested against SpiceDB 1.56 (in memory) and OpenFGA 1.21 in CI: revocations reaching search and
  reads, folders, exclusions, wildcards, caps, two tenants, lapses, the recheck. Probed against SpiceDB on Postgres (its
  idle checkpoints, the missing Watch). Not run against a hosted engine (AuthZed, Auth0 FGA), and SpiceDB's message for an
  expired cursor hasn't been checked live.
