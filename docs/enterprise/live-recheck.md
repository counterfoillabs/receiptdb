# The live recheck at the source

For sources where a synced copy of the readers isn't fresh enough: the API server reads a document's permissions
again before it returns anything built from it. The modes, what fails closed, the bound, the cost, monitoring.


A synced document's readers are a copy, as fresh as its connector's last pass: about a minute for a watcher, the
schedule's interval for the others, and older when a sync has stopped (an expired token, a lapsed licence, a crashed
watcher). For a source where that isn't good enough, the API server can read a document's permissions again before it
returns anything built from it, and leave the record out unless the caller can still read every rechecked source
behind it:

```bash
receipt-ee sync sharepoint <drive id> --name sp-legal --watch --recheck always   # every read
receipt-ee sync gdrive --folder-ids <id> --name drive-hr --watch --recheck behind # only while the syncs are behind
```

- **Modes.** `always` rechecks every read of the connector's records. `behind` rechecks only while the connector's copy
  was last known current longer ago than `--recheck-bound` (default three of its intervals; the clock
  `ReceiptDBConnectorSyncOverdue` uses, `caught_up_at`: [Change-driven syncs](connectors/change-feeds.md)), so a stalled sync
  degrades to live checks instead of serving stale access, at no cost while it keeps up, a daily full sync whose
  interleaved passes keep applying the feed included; it turns on at the bound (the feed no longer read, a full sync
  that failed and is being retried, retractions parked over the limit, whose documents its rechecks then drop as gone)
  and off within 30 s of the clock advancing. `off` (a new
  connector's) rechecks nothing. The mode is kept until a run passes `--recheck` again: a one-off
  `receipt-ee sync --full` beside a watcher started `--recheck always` leaves it on. `receipt-ee connectors list` shows
  each connector's mode and when its row was last written; `receipt-ee connectors forget <name> --retract` retires a
  decommissioned connector, whose records would otherwise stay rechecked (and dropped) for good, and retracts its
  documents ([Running syncs safely](connectors/operations.md)). SharePoint, Google Drive, Confluence and the filesystem can be rechecked; **Slack and the object stores can't**
  (a private channel's readers are a paged membership read and a user lookup per member, too slow for a request; an
  object store's readers are the deployment's readers map, not the store's): `--recheck always` or `behind` on Slack, S3,
  GCS or Azure Blob exits 2, unless `--engine-readers-only` is given, when the engine alone is rechecked.
- **Fail-closed.** Anything short of a positive answer in time drops the record: the source answers that the caller may
  no longer read it, that it is gone (deleted, trashed), a 403, a 5xx, a 429, a dropped connection, no answer within
  `RECEIPTDB_RECHECK_TIMEOUT` (2 s for the whole request's rechecks), or a connector the server can't build. The one
  exception is the server's own load: a read still waiting for a slot at the deadline was never sent and says nothing
  about the document, so the request answers 503 instead of returning fewer results (below). A source
  that answers 429 is left alone for its `Retry-After` (at most 30 s; 5 s without one), and one that times out or
  answers 5xx five times in a row for 5 s: its records drop meanwhile without a request, so its callers get fewer
  results for the hold. A throttle drops rather than answering 503 as a full queue does: it is the source's answer
  about its own capacity, and a 503 for every search touching a held connector would let one source's quota refuse
  every search, where the drop keeps the other sources' records (the source's quota is sized below, "What it
  costs"). A recheck never widens a read: the copy decides first, and the recheck only removes.
- **The reads it covers** are those that return record content through the access filter, in the API server: search
  (vector, hybrid and keyword; it reads 2k hits so that k remain when some drop, fewer when more than k drop, and rechecks the top k's documents first), a record
  (`GET /v1/records/{id}`, a 404 as for one the caller can't read), the record listing and `descendants` (left out;
  paging carries on: follow `next_after` until it is null, since a page can be shorter than its `limit`; a listing
  page whose rechecks ran out of slots returns the part it decided, in order, and `next_after` continues from there), `lineage`, `explain`, `history` and `verdicts` (the record's root sources decide), a cache lookup
  (a cached answer whose source was revoked is a miss), an answer recorded (`POST /v1/answers`, `cache/store`: an input
  that fails is refused as an unreadable input is, 404 `unknown inputs`), and the MCP endpoint's `search`, `explain`
  and `record_answer`. Hits from one document share one read. **It is the API server's:** the CLI, `receipt mcp` (the
  stdio server), the Python library and its stores (LangChain, LlamaIndex, LangGraph, Haystack and Semantic Kernel)
  read through the ledger directly and are decided by the copy. Not rechecked either: the `audit` routes (`/v1/followups`,
  `/v1/audit/answers`, `/v1/events`) and DSR access, which apply no reader filter by design; a caller who may bypass,
  reading as nobody in particular; memories; and writes.
- **Who it decides for.** The principals the read was decided with: a bound key's or a signed-in user's own, else the
  ones the request names (`policy.principals` and `policy.user`), none for an anonymous caller. An answer is rechecked
  for the caller's own principals (a `user` the request names is then ignored, as in a search), else for the
  `principals` or `user` the request names (a backend recording answers
  for its users passes them, as for the search that found the inputs), else for the inputs' existence only. The answer
  keeps what was rechecked: `meta.recheck` (when, for whom, each source's URI, connector, outcome, time and whether
  the answer was the cache's), which
  `explain`, `lineage` and `/v1/audit/answers` show; a cache hit's answer carries its cached answer's.
- **The bound.** A source's answer is kept for `RECEIPTDB_RECHECK_CACHE_SECONDS` (10 s) per connector and document,
  shared by every caller and decided for each by their own principals; no answer is never kept. So a revocation at the
  source reaches a rechecked read within that TTL plus one request, beside the caller's own groups' bound
  (`RECEIPTDB_AUTHZ_CACHE_SECONDS`, also 10 s).
- **The copy is corrected by the sync.** A recheck that finds a document's readers changed, or the document gone,
  marks it for the connector's next pass (a change feed's connectors; the others' next full sync reads everything
  anyway); the server never writes labels itself.
- **What it costs.** A search reads 2k hits and rechecks the top k's documents, the rest only if some of those drop;
  each document's requests (the item and its permissions; a Confluence page's levels) are sent at once; concurrent
  requests needing one document share its read; and a decision that resolves no group by name and marks nothing takes
  no second connection. At most `RECEIPTDB_RECHECK_CONCURRENCY` (32) document reads are in flight per server process,
  and the wait for a slot counts against the deadline. Each connector's client keeps its connections to the source
  open past the cache's TTL (that plus 5 s, at least 60 s), so the read after an expiry doesn't open new ones. One
  search, cold, adds about the slowest of its k document reads
  ([benchmarks.md](../benchmarks.md#the-live-recheck-at-the-source)), so size by the source's tail, not its median. Warm,
  it reads nothing from the source; the search after an expiry, one read. A process sustains about
  `RECEIPTDB_RECHECK_CONCURRENCY` ÷ (k × one request's round trip) searches a second over distinct documents (32 at
  k = 10 and 100 ms); past it, a request whose record would drop only because a read waited for a slot it never got
  answers **503 with `Retry-After`** (MCP: an error to retry), never fewer results, a refused input or a 404. The throughput limit is measured against a mocked source. Against Drive (Drive's second validation pass), back-to-back
  cold searches met no throttling. **The source's quota bounds it too.** SharePoint's is per app and per tenant (Microsoft's "Avoid getting
  throttled or blocked in SharePoint Online", 2025-10-02): 1,250 resource units a minute and 1,200,000 a day at up to
  1,000 licences, 2,500 a minute at 1,001 to 5,000, up to 6,250 at 50,000 and more. A document's recheck is an item
  read (1 unit) and a permissions read (5), so the smallest tier allows about 208 document reads a minute: about 20
  cold searches a minute at k = 10 over distinct documents, beyond what the cache answers (SharePoint's live validation met this limit). Past it Graph answers 429 and the connector is held (above, "Fail-closed"): its callers get
  fewer results for at most 30 s, counted as `receiptdb_recheck_total{outcome="throttled"}`, and
  `ReceiptDBRecheckFailing` counts it among the outcomes with no answer. A sync whose app is the server's
  `GRAPH_ACCESS_TOKEN` spends the same minute (a delta page 1 unit, a permissions read 5 an item): register a
  separate app for the server's recheck credential to size the two apart.
- **Credentials in the API server.** The server builds each rechecked connector from the specification its syncs
  record (`ee_connectors`: the drive, folder, organisation domain, link rule, Google group IDs, Confluence space and
  principal, directory) and its own read-only credential for the connector's type: `GRAPH_ACCESS_TOKEN`,
  `GOOGLE_ACCESS_TOKEN`, `CONFLUENCE_URL`, `CONFLUENCE_EMAIL` and `CONFLUENCE_API_TOKEN` (each with `_FILE`), never a
  setting a database row names. Use the `_FILE` form for a token that expires: it is read again at each use, so a
  rotated file reaches the next recheck, where a plain variable that expires makes every recheck an `error` until the
  pod restarts (and `ReceiptDBRecheckFailing` fires after 10 minutes); a Confluence connector is rechecked only against the server's own `CONFLUENCE_URL`, and
  a filesystem connector needs its directory mounted at the same path. **One credential per type per server:** two
  tenants whose SharePoint connectors need two Entra apps can't both be rechecked by one deployment of the API. A
  connector the server can't build (its type's credential missing, a directory not mounted) is `unconfigured`: its
  records drop, `GET /v1/status` says why (`queues.connectors.<connector>.recheck`, with the mode, whether it is active,
  the bound and the credential it reads), and `ReceiptDBRecheckUnconfigured` fires. On the Helm chart, put the source
  tokens in `connectorSecret` and set `recheck` on the connector's entry: the API pods hold them only then
  ([ops/deploy.md](../ops/deploy.md#kubernetes-helm)).
- **The label map in force is the server's** (`RECEIPTDB_SOURCE_LABELS` on the API server), read again within 30 s of
  an edit to the file. It can only tighten what the copy allows: a label it doesn't name drops the document, one that
  only it names adds its clause. When it differs from the one the connector's last sync ran with, `/v1/status` says so
  (`label_map`), nothing is dropped for that, and the recheck marks a document for the sync only when its permissions
  changed, not for what the two maps make of its labels. A connector whose sync reads labels with a map is
  `unconfigured` on a server with none: a label added at the source since the sync would go unseen.
- **A lapsed licence doesn't stop it.** After the grace period the syncs stop, the copy ages past its bound and a
  `behind` connector's recheck starts; an `always` connector's goes on.
- **Monitoring.** `receiptdb_recheck_total{tenant,connector,outcome}` (allowed, denied, gone, error, timeout, throttled,
  unconfigured, overloaded: the request answered 503), `receiptdb_recheck_seconds` (each source read), `receiptdb_recheck_request_seconds` (the time a
  request spent on it) and `receiptdb_recheck_queue_seconds` (the wait for a slot); `ReceiptDBRecheckFailing` when
  more than `prometheusRule.recheckFailingShare` (5%) of a connector's rechecks get no answer for 10 minutes, and
  `ReceiptDBRecheckOverloaded` when any request answered 503 for want of a slot for 5 minutes (raise
  `RECEIPTDB_RECHECK_CONCURRENCY`, or run more API processes). A
  response never says what was dropped; the request's log line gives the counts by outcome.
- **Readers from an authorization engine** ([A document's readers from the engine](engine-readers.md)). A connector synced with
  `--engine-readers` is rechecked against the engine as well: one CheckBulkPermissions (SpiceDB) or BatchCheck (OpenFGA,
  in batches of 50) for the caller's subjects on the document (`user:<name>` as the engine's user, by the directory's
  `externalId` under `external_id`; `group:id:<g>` as the group's userset; a `domain:` principal has none), within the
  same deadline and with no connection held. The record passes when any subject has the permission. The engine
  evaluates exclusions, intersections, wildcards and caveats itself (a caveat without its context is a denial), so the
  copy's approximations never widen a read. No subject the engine knows is `denied`; an error or a timeout drops. Under
  conjunction both the connector's checker and the engine's must allow; under `--engine-readers-only` the engine's
  alone. Its answer is per caller, so it is kept per document *and caller's subjects*, for the same TTL. `behind` turns
  on when either copy is older than its bound: the connector's syncs, or the watcher's feed (`--recheck-bound`, else
  three of the watcher's `--poll`). A denial where the copy allowed marks the object for the watcher. Counted under
  `connector="spicedb"` (or `openfga`); `/v1/status` gives the engine's part under `recheck.engine`. The API server
  needs the engine's settings (`RECEIPTDB_AUTHZ_*`, which it has for users' groups), nothing more.
- **Status:** built and tested against stand-ins for Graph, Drive and Confluence, and against SpiceDB and OpenFGA in CI;
  run live against SharePoint and Google Drive, with the figures under "What it costs" above
  ([SharePoint](../validation/README.md), [Drive](../validation/README.md)). Not measured against a live Confluence site or the engines' hosted forms.
