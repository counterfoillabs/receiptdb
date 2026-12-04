# Change-driven syncs

For whoever runs a SharePoint, Drive or object-store connector with `--watch`: how the change feed is followed,
the revocation bound and how it was measured, lapsed cursors, mass deletions, running it and sizing it.


SharePoint (Graph's `delta`) and Google Drive scoped by a shared drive or folders (`changes.list`) have a change feed.
`receipt-ee sync … --watch` keeps running: every `--poll` seconds (default 60, counted from the end of one pass) it reads
the feed from where it last stopped and re-reads each item the feed names; once a day (`--full-every`, default 86400) it
runs a full sync as the backstop.

- **The feed is never trusted, only followed.** It marks the items that changed, durably and with the cursor that
  follows them in one transaction; each is then read again from the source, permissions first, and applied as a full
  sync applies a listed document. A feed's duplicates, ordering and partial payloads don't matter, and nothing marked is
  lost to a crash: it is replayed, or still marked.
- **Revocations first.** Deletions and permission changes are applied before any new or changed document's text is
  fetched or its permissions read, so a bulk upload doesn't hold a revocation behind it; a permission change on a
  document whose content changed too is applied before its new text is fetched.
- **Sharing changes on SharePoint.** Graph's delta reports a permission-only change only when asked, and the connector
  asks (`Prefer: deltashowsharingchanges` on every delta request) under the same read-only permissions,
  `Files.Read.All` and `Sites.Read.All`: a grant added to or removed from a file comes back as the file, within the
  bound below. **A grant changed on a folder** answers Graph's 410 `resyncRequired` under those permissions: a counted
  lapse, and the full sync in the same pass applies it, so for a folder-level change the bound is that full sync's
  listing (every item's permissions read: hours for a drive of 100,000 files under Graph's throttling), not a poll.
  With `Sites.FullControl.All` granted to the app, Graph reports the folder itself instead, and the folder's path below
  applies within a poll; the connector works either way and never needs it (it can change every site's permissions,
  which a read-only indexer shouldn't hold). A read naming only the drive's root, a change Graph didn't attribute to an
  item, is counted (`feed_unattributed` in the pass's report, one warning a pass) and applied by the backstop.
- **A folder's permissions.** Drive reports a folder's sharing change on the folder only (SharePoint under
  `Sites.FullControl.All` the folder, and sometimes an item below it with grants of its own beside it): every known
  document below it is read again (none is fetched). A folder is also in a feed when something below it changes; one permissions
  request tells whether its own permissions did (a digest is kept, never the readers), so the rest isn't re-read. A folder moved into a `--folder-ids` or `--folder-id` scope has its documents
  listed and synced; one moved out has them retracted, within `--retract-limit`.
- **The bound.** A permission change or a deletion at the source reaches ReceiptDB within the source's own feed lag,
  plus `--poll`, plus the time to read the feed and apply the deletions and permission changes ahead of it: about a
  minute plus the source's lag at the defaults. Content changes don't count against it, and neither does a full sync,
  the watcher's or a one-off `receipt-ee sync` (`--full`, or a CronJob's daily one): while its listing runs, the feed
  is read and revocations applied every `--poll` seconds, and once more at its end however the listing ended (a
  revocation that arrives with an edit to the same file is the exception: the feed reports a content change, which
  may wait, with its revocation, for the first pass after the full sync ends). Nor does
  it stop the connector's clock, which `ReceiptDBConnectorSyncOverdue` and a `behind` recheck read (`caught_up_at`):
  each interleaved pass that reads the feed to its end advances it, as a pass that ends `ok` or `partial` does, so a
  backstop going well pages nobody and rechecks nothing however long its listing takes. What holds the clock is what
  waits for a person: retractions parked over the limit, and a full sync that didn't complete (below). Once the
  relabel commits, `search` and `ask` leave the document out for every caller, cached answers included; a caller's own
  groups have their own bound (`RECEIPTDB_AUTHZ_CACHE_SECONDS`, the directory). Run live against SharePoint
  ([live validation](../../validation/README.md),
  its second pass), at the default poll a file's revocation reached search within a poll or two of the change, and a
  folder's later, after the lapse and full sync its changed grant sets off (below); against Google Drive
  ([live validation](../../validation/README.md),
  its second pass, and a Google Workspace trial in its fourth), a file's or a folder's within one poll, a folder's
  sharing change being in Drive's feed itself; the tests
  run against stateful fakes. Confluence, Slack, the filesystem and an object
  store without `--events` have no feed: their bound is their schedule's interval plus one sync's duration. An object
  store's bound is its queue's delivery lag plus `--poll`.
- **A lapsed cursor is loud and repaired.** A cursor the source refuses (Graph's 410, its resync after a folder's grant
  changed included; Drive's 400 or 404 for the page token: its tokens don't expire, so a refusal there is worth
  reporting) is counted (`lapses`,
  `receiptdb_connector_cursor_lapses`), logged as a warning, and followed at once by a full sync. A first pass after
  the upgrade, and a full sync that is due, aren't lapses; a feed request refused for another reason makes the pass
  `incomplete`, the cursor kept.
- **A full sync that doesn't complete is retried on a schedule.** Only a complete listing resets the `--full-every`
  clock. After one that failed (SharePoint's enumeration throttled past the retries) or was cut short (a Drive folder
  the token can't list), the passes stay incremental while the cursor was kept (the feed is whole), and the full sync
  is tried again after 15 minutes, then 30, an hour and so on, doubling up to `--full-every`: one full listing of the
  drive per retry, not per poll (the count in a row is `last_full.full_incomplete`, and a restart keeps the schedule).
  Without a cursor (a lapse, or SharePoint's enumeration cut short before it ends in one) only a full sync can run:
  a pass before its retry is due reads and writes nothing (the log says when the next runs; its `--json` line has
  `"waiting": true` and no `mode`), and the status keeps the incomplete one. What one unlistable
  folder costs: **nothing is retracted for the connector** until a full sync completes (a document deleted at the
  source is still retracted when the feed names it); permission changes and new content keep landing through the
  feed. Each incremental pass while the full sync is behind is `incomplete` (`backstop_due` says when the next runs),
  and neither those nor the retries' interleaved passes advance the connector's clock (they apply revocations, but
  can't confirm what is gone), so `ReceiptDBConnectorSyncOverdue` fires after three polls plus the rule's five minutes,
  until the folder is readable again or removed from the scope. A full sync stopped by SIGTERM (a rollout) isn't one
  that failed: its report says `stopped`, and the restarted process's full sync advances the clock from its first
  interleaved pass (unless the listing had failed before the stop: that one still holds it). A retraction that fails
  (a lock or a cascade timing out) makes its pass `incomplete` and holds the clock until a pass retries it and
  succeeds: at a connector with a feed the next pass does, not the next full sync.
- **An item that can't be read keeps its place.** A 403 is an error, never a deletion: the item stays marked with the
  reason (scrubbed of paths) and is tried again each pass, through full syncs, until it applies.
  `ReceiptDBConnectorDirtyStuck` alerts when the oldest has failed through `connectorMissedIntervals` full syncs.
- **Mass deletions.** The items one pass finds gone count against `--retract-limit` as a full sync's do; over it, none
  is retracted, the pass is `refused`, and they are set aside until the next full sync or a pass with
  `--retract-limit 1` (a later change at the source to one of them brings it back). The passes after it end `ok`, but
  the parked items hold the connector's clock (`parked_items` in the status, `receiptdb_connector_parked_items`), so
  `ReceiptDBConnectorSyncOverdue` pages after three polls plus five minutes and stays until someone acts, and a
  `behind` recheck drops exactly those documents (gone at the source) meanwhile. A full sync that refused retractions
  holds it the same way until a full sync under the limit (`--full --retract-limit 1` if they were deleted) completes.
- **Running it.** `--watch` is a process, not a job: on the Helm chart, a `connectors:` entry is a Deployment of one
  replica ([ops/deploy.md](../../ops/deploy.md#kubernetes-helm)). It loads the embedding model once, takes the connector's lock for each pass
  (a one-off `receipt-ee sync` gets in between two passes; a pass that meets one waits for the next poll), stops
  between batches on SIGTERM (what it didn't apply is applied by the next process), backs off on a database or source
  error, and exits 1 once the licence's grace period has passed. Without `--watch`, `receipt-ee sync` runs one pass:
  incremental when the connector has a feed, a cursor and a full sync within `--full-every`, a full sync otherwise or
  with `--full`; so a CronJob works too, at its schedule's bound.
- **Sizing.** A pass reads the connector's state a page at a time (500 rows), never the whole of it, so a watcher's
  memory doesn't grow with what the connector holds: it is its embedding model's, one batch's and the file it is
  reading's. On 8-vCPU servers (`bench/sync_memory.py`, 200,000 documents with 20 readers each, the `hash` embedder;
  `bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`, `results-sync-memory-session.json` and
  `results-sync-memory-transaction.json`) a pass added under 13 MB to the process, beside the file it is reading, whose parse the [parse bounds](reference.md#parse-bounds) cap, refusing a
  file that would cost more (an Office file's pictures within four times `--max-bytes`); the default model,
  BAAI/bge-small-en-v1.5, and a batch of 64 new documents while it embeds take the rest. The chart requests 768Mi a
  watcher (`connectorResources`) and sets no limit; a limit of yours should allow the model, a batch, a file's parse
  and some headroom. Time: on the same servers a pass with nothing to do took about 0.05 s, and a full sync about
  6 s comparing 200,000 unchanged documents with the state, on top of the listing's requests. During a full sync the clock's interleaved pass is checked before each
  listed document and each batch's write, so it runs at most one step late: one listing request, one document's fetch
  and read (a parse within its bounds), or one batch's write.
