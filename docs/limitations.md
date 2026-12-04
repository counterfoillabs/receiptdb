# Known limitations

This page lists what isn't done or hasn't been proven yet in this release candidate of 1.0.0, so
nothing here should surprise you in testing. If you hit something that isn't listed, tell us.

## Maturity
- **What is stable is frozen.** The stable routes' OpenAPI document is frozen and checked in CI, and every route,
  command, client method and adapter carries its tier ([stability.md](stability.md)); beta ones may change in a
  minor release and experimental ones in any release, each change listed in [CHANGELOG.md](../CHANGELOG.md) with
  upgrade steps.
- **One database server per run.** Benchmarks go up to 1 million chunks on one PostgreSQL
  instance, with the API on its own server: up to 8 processes on 8 vCPUs and 32 on 32. Recovery after a database
  outage is tested (each replica serves again within about a second of the database accepting connections). A
  failover to a synchronous standby under writes and erasures has been run on a local pair, and lost nothing that had
  returned ([ops/postgres.md](ops/postgres.md#high-availability)); the same failover between servers, a managed
  service's forced failover and load tests with several API replicas through one come before 1.0.0
  ([releases.md](releases.md#release-candidates)), and read replicas for search aren't supported yet.
- **Set the environment before connecting.** An application that embeds the library and adds new environment
  variables while ReceiptDB connects in another thread can crash on glibc before 2.41: libpq reads the environment
  while it connects, and glibc's `setenv` reallocates it. Set the variables first, or run on glibc 2.41 or later.
  `receipt serve` sets its own before anything connects.
- **Search needs an HNSW index.** Until it's built, search is exact and slows down as the corpus
  grows; the server warns and `/v1/status` says so, but nothing stops a deployment that ignores both
  ([ops/scaling.md](ops/scaling.md#the-search-index)).

## What leaves your network

Nothing, unless a setting names a destination, and no telemetry, by default or ever. Each destination with its switch
is listed in [ops/security.md](ops/security.md#what-leaves-your-network).

## Tested against mocks, not live services
- **Haystack and Semantic Kernel.** The Haystack document store passes Haystack's own test kit (3.3) and the Semantic
  Kernel collection runs the scenarios that framework's connectors are tested with (1.45, which ships no kit), both
  against a real ledger with fake embedding models, not a hosted model. Haystack's extended kit (`delete_all_documents`,
  `delete_by_filter`, `update_by_filter`) isn't implemented, filters are evaluated in Python over what the policy lets
  the caller read (Haystack) or refused (Semantic Kernel), and neither has a remote form over the HTTP API. Each
  framework's handle (a Haystack document ID, a Semantic Kernel collection and key) is a `part` record of the source, so
  one text under two handles is two records; neither store returns vectors, and the Haystack kit passes with its
  document equality relaxed to the ID, the content and the caller's metadata. Semantic Kernel 1.45 pins `mcp<2` while
  `receiptdb[server]` and `receiptdb[mcp]` need `mcp>=2.2`, so `receiptdb[semantic-kernel]` can't share an environment
  with them; CI tests it in its own job.
- **Enterprise integrations** (the identity providers, the connectors, the authorization engines, the key
  providers): which have run against the live service and which only against mocks or stand-ins, each with its
  evidence, is one table, [the status of each integration](enterprise/README.md#status-of-each-integration).
- **Importers.** Qdrant, Weaviate and pgvector imports are tested against the real software in CI (Qdrant 1.19,
  Weaviate 1.39, named vectors and a Weaviate tenant included), but with anonymous access, so their API keys aren't
  exercised; Pinecone's against Pinecone Local, its emulator, and once live against a hosted serverless index
  (2026-10-21, `docs/validation/README.md`: the API key, paging past 100 IDs, namespaces, re-runs and prune). Elasticsearch (9.5), OpenSearch (3.9) and Chroma (1.5) imports are tested against the
  real software in CI, also with security off, so Elasticsearch's API keys, OpenSearch's basic authentication and
  Chroma's tokens are tested against stand-ins only; Elasticsearch before 8.19 is handled from its documented behaviour
  (a stand-in for the 400), not run. Amazon OpenSearch Service's request signing (SigV4) isn't supported: use its
  fine-grained access control's internal users (basic authentication). Milvus and MongoDB Atlas Vector Search have no
  importer.
- **Scanners.** The Lakera adapter is tested against a stand-in for its documented API, and Prompt Guard
  with a stand-in for the model; neither has been checked live yet (`tests/test_scanners.py` has both live checks,
  run with a Lakera key and the gated weights). Personal-data detection runs the real Presidio model in process
  nightly, but a remote analyzer service (`RECEIPTDB_PII_URL`) is met in tests through a mocked transport only, and
  the chart's analyzer is rendered, not run.
- **Privacy-request platforms.** OneTrust and Transcend are exercised against stand-ins for their documented APIs,
  not live tenants.
- **SIEM sinks.** Each runs in CI against an OpenTelemetry Collector's receivers (its Splunk HEC receiver standing in
  for Splunk), not against Splunk or a hosted SIEM.

## Erasure

Each is explained in [compliance/erasure.md](compliance/erasure.md):

- **Erasure doesn't reach backups by itself**: replay the saved certificates after a restore (`receipt erase --replay`) and limit backup retention
  ([compliance/erasure.md](compliance/erasure.md#erasure-doesnt-reach-backups-by-itself)).
- **What a legal hold keeps through an erasure stays in the database**, readable with the deployment's API key (with Enterprise's scoped keys, to the `audit` and `admin` scopes),
  until the last hold covering it is released; a retention requirement keeps records the same way until its period ends
  ([compliance/erasure.md](compliance/erasure.md#what-a-legal-hold-keeps-through-an-erasure-stays-in-the-database)).
- **Retention requirements match by record kind only**
  ([compliance/erasure.md](compliance/erasure.md#retention-requirements-match-by-record-kind-only)).
- **`receipt verify-erasure` can't check content or backups**
  ([compliance/erasure.md](compliance/erasure.md#check-an-erasure-independently)).
- **The event log grows until it's archived**, and an archive keeps the events as they stood: a later erasure can't
  redact what they say about the subject ([compliance/erasure.md](compliance/erasure.md#the-event-log-grows-until-its-archived)).
- **Erased records leave tombstones**: the ID, kind, timestamps, place in the lineage graph and keyed hashes
  (plain digests a guess can confirm, without `RECEIPTDB_SUBJECT_SECRET`)
  ([compliance/erasure.md](compliance/erasure.md#erased-records-leave-tombstones)).
- <a id="embeddings-and-generated-text"></a>**Embeddings and generated text** about a person are erased with them;
  text sent to a hosted model is held by that provider, and ReceiptDB can't erase it there
  ([compliance/erasure.md](compliance/erasure.md#embeddings-and-generated-text)).
- <a id="personal-data-the-detector-doesnt-find"></a>**Personal data the detector doesn't find** isn't labelled:
  erasure still rests on what the writer declares. The built-in engine (`RECEIPTDB_PII_ENGINE=patterns`) finds no
  names or postal addresses; the national identifiers are found only when the entity list names them, or your deny file names the type
  ([compliance/erasure.md](compliance/erasure.md#personal-data-the-detector-doesnt-find)).
- <a id="what-the-log-and-certificates-may-contain"></a>**What the log and certificates may contain**: reasons and
  staff identifiers stay in the log in plaintext ([compliance/erasure.md](compliance/erasure.md#what-the-log-and-certificates-may-contain)).

## Scope
- **Vectors are stored as 16-bit floats** (`halfvec`). Each value keeps about three significant
  digits and must be within ±65,504; normalised embeddings always are, and others are refused with an
  error. Search recall measured the same as at 32 bits on real embeddings. On the synthetic million-chunk corpus at
  the settings ReceiptDB picks (`ef_construction=256`, `ef_search=400`), three builds of each found 0.996 of the true
  top 10 against 32-bit's 1.000, with an index 40% smaller (1,219 against 2,048 MB) that builds and searches as fast;
  at narrower searches the two are within a point
  ([benchmarks.md](benchmarks.md#the-headline-figures-re-measured)); a vector read back from the ledger is the rounded one. The HNSW index
  takes up to 4,000 dimensions.
- **ReceiptDB can't see the database host's memory or its memory limit.** A search-index build is sized from its
  graph and bounded by `RECEIPTDB_INDEX_BUILD_MEMORY_MB` or the server's `maintenance_work_mem`; whether the host has
  that much free is for you to set ([ops/scaling.md](ops/scaling.md#the-search-index)).
- **The built-in grounding check is lexical.** It requires an answer's words, and every number, to
  appear in its sources, which catches invented figures and facts outside the sources. It doesn't
  catch a paraphrase that changes the meaning (use `RECEIPTDB_GROUNDING=model`, which asks your configured model),
  and can flag a correct answer that paraphrases heavily.
- **Vault's dynamic database credentials are not supported.** A database password from Vault must come from a
  static role, which rotates the password of a role that persists ([ops/security.md](ops/security.md#secrets-from-vault)):
  the server creates and migrates tables at runtime, and a role per lease would own them until it was dropped.
- **Rate limits are per process, and off by default.** `RECEIPTDB_RATE_LIMIT` limits each caller's requests a
  second and `RECEIPTDB_AUTH_FAILURES_PER_MINUTE` each client address's failed authentications, each in
  every server process: with N replicas of W workers a caller may make N x W times the rate. Neither is shared across
  replicas (that would be a database write per request); for a limit exact across a deployment, put one in front of
  the API. Enterprise's daily quotas per tenant are exact across replicas; after a database failover a
  day's count can be short, never over (`docs/enterprise/tenants.md`).
- **Egress labels are enforced where the destination is declared.** A search that doesn't say where
  its results go (`Policy.destination`) isn't filtered by them. `receipt ask` and the MCP server
  (`RECEIPTDB_MCP_DESTINATION`) declare it; your own code should pass it for each model it calls.
- **Re-answering needs your answerer.** `reanswer_followups()` calls a function you supply (or the
  configured model in `receipt follow-up --reanswer`). By default "changed" means different text after
  normalizing case and punctuation; `receiptdb.llm.ModelSameAnswer` judges meaning instead. The word diff does a
  bounded amount of aligning (at most about 1,000 differing words a side, fewer when the two sides share little
  besides common words); a differing stretch beyond it shows as one removal and one addition. Over
  HTTP, and through the MCP tool `record_answer`, an answer is at most 250,000 characters.
- **`erase(compact=True)` locks the ledger while it runs.** It uses `VACUUM FULL`, which blocks reads
  and writes on `records`, `vectors` and `vector_store` until it finishes, for longer the larger the ledger. Schedule compaction for a quiet window, or batch erasures and compact once.
- **Very large cascades take time.** Retracting, relabelling or releasing a source with a million derived records
  runs in one transaction; writes to those records wait for it. A retraction, supersession, quarantine, `mark_stale` or relabel of more than 20,000
  records keeps its work in the database, in batches of about 20,000, so the process's memory doesn't grow with the
  cascade; a release still lists every record it reaches.
  With two million, on a separate database server, relabelling took 219–224 s and retracting 100–108 s
  ([benchmarks.md](benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)); with ten million,
  relabelling took 1,331 s and retracting 565 s. A cascade that outlasts `RECEIPTDB_CASCADE_TIMEOUT` (600 s) rolls
  back with a clear error; at the rates measured that is around four and a half million derived records for a
  relabel, and more than ten million for a retract. Raise the timeout or narrow the operation
  (retract by IDs) beyond that. A cascade reports its progress in the server log and the
  `receiptdb_cascade_in_progress_records` metric while it runs. One that keeps finding children committed
  under it while it runs (20 passes) rolls back too, with `CascadeContention` (HTTP 409): retry when the
  writes pause. Large cascades (more than 20,000 records) are bounded deployment-wide by
  `RECEIPTDB_CASCADE_SLOTS`; one beyond it is refused at once, with nothing changed and a `Retry-After`, never
  queued: the API's callers retry (`CascadeBusy`, HTTP 503; `CascadeBusyError` in the library, beside
  `CascadeContentionError` and `CascadeTimeoutError`), and the CLI waits for a slot. Chunked execution (several
  transactions, resumable) isn't built:
  it would change what readers can see mid-way, and no deployment has needed it.
- **The change feed is read from the primary.** Each event gets its feed position when the feed is first read
  after its transaction commits, so `GET /v1/events` and webhook delivery write as they read and
  need the primary, not a read replica. Events appear in that order, close to commit order: a long transaction's
  event appears when it commits, after events committed meanwhile, and none is skipped or repeated. Event IDs are
  64-bit integers and jump far ahead (to at least the database clock in microseconds since 1970)
  after any PostgreSQL start (a crash restart, a planned restart), failover or restore, when the feed forks so that no
  ID is handed out twice (the floor is the clock's at each start, so a database host that starts PostgreSQL with its
  clock far ahead moves IDs ahead for good: keep it on NTP); a consumer
  whose cursor names an event a restore or an asynchronous failover lost sees some events again, and only an event
  that committed in the instant of the restore point, out of ID order, can be missed
  ([ops/backup-restore.md](ops/backup-restore.md#the-change-feed-after-a-restore)).
- **A dry run is a real run, rolled back.** `dry_run=True` takes the same locks as the operation,
  so it waits for, and briefly blocks, writes to the records it reaches, and it uses up sequence
  numbers (event IDs, for example). Nothing it does is kept. For a preview that takes no locks and
  writes nothing, use `impact_preview(uri)` in the library (the MCP server's
  `impact_of_retracting` tool uses it); the HTTP API has no such route yet.
- <a id="what-the-scanners-see"></a>**What the scanners see.** The ingestion scanners and the detector screen a source's
  text whole as it is written, and a framework adapter's document (text written as chunks under a reference) one write
  at a time: each write's new chunks for a document are joined and screened together. So an injection split across
  two chunks of one write is seen whole, but one split across two writes of the same document (a document indexed in
  two `add_texts` calls) is not: each half is screened alone. A hold takes the whole document record, the chunks it
  already had included ([guides/content-safety.md](guides/content-safety.md#framework-documents)).
- **Keyword and hybrid search are English-only** (Postgres's English stemmer), and don't search text
  encrypted with crypto-shredding. Hybrid is opt-in in the library (`mode="hybrid"`); the CLI and MCP
  server use it by default.
- **File ingestion** (`receipt ingest`) reads Word, PowerPoint, PDF text layers and text formats.
  There's no OCR for scanned documents or images, and no older binary Office formats (.doc, .ppt).
- **Ingested files are labelled unknown provenance, your own included.** `receipt ingest` has no option that vouches
  for a file's origin, so `receipt explain` shows `[unknown-provenance]` on everything it reads, even with
  `--trust verified`. Vouch for a folder afterwards with one logged relabel, `receipt relabel --prefix
  file:///path/ --labels '{"unknown_provenance": false}' --reason "..."`
  ([getting started](getting-started.md#3-ingest-your-documents-then-ask)); the library and the API take
  `"unknown_provenance": false` in a source's labels when it is written.
- **The HTTP API expects vectors from the client**, except the memory endpoints. Embed in your app,
  or use the Python stores, which do it for you.
- **SAML** isn't supported directly. Use OIDC, or an identity broker such as Keycloak or Dex in
  front of a SAML-only provider ([enterprise/identity.md](enterprise/identity.md#saml-only-identity-providers)).
- **Multi-tenancy** (one schema per tenant) is tested with a handful of tenants, not thousands. SSO
  sign-ins work in the tenant whose directory provisions the user, and each tenant may have a webhook
  endpoint of its own.
  Per-tenant usage counters add one upsert per request on the tenant's daily counter row, which serialises a
  tenant's concurrent requests; the benchmarks don't measure them yet.
- **LlamaIndex metadata filters** (`MetadataFilters`, `doc_ids`, `node_ids`) aren't supported; use a
  ReceiptDB `Policy` in the query instead.
- **The LangGraph store filters in Python and keeps no TTLs.** `ReceiptStore`'s `filter` is applied after the
  ledger's policy, so a search whose filter matches little reads every item under the namespace prefix (a
  prefix holding one user's memories reads only theirs). `put(..., ttl=...)`
  is refused (`supports_ttl` is false): an expiry is a `valid_to` label, which a read never extends. A search with
  a `query` returns only items with indexed text, where `InMemoryStore` also appends unindexed ones. An erasure
  closes the keys it reached: a put there is refused (`ErasedSourceError`), as any content at an erased URI is;
  write under a new key. A `put` whose value a scanner holds returns nothing, as `BaseStore`'s does, and logs a
  warning, while `get` keeps returning the earlier value: pass `on_held="raise"` to get `HeldValueError` (after the
  batch commits) so the agent knows. The memory API says it in its response instead: `held` on each memory and on
  the call. A held conversation changes no memory in force: an update it makes is recorded as a competing claim
  (`contests`), as less trusted content's is, and a deletion it makes is `NONE`, the memory kept.
- **Returning to an earlier version's exact text** at the same URI is refused (`SupersededSourceError`),
  since it was superseded on purpose. `receipt ingest` and the connectors handle it by writing it as
  a new version; your own code can pass `version_tag` (kept with the source, so its receipts re-hash; don't
  put personal data in it).
- **Transaction-mode poolers serve the API only.** The CLI, the MCP server over stdio and the
  Python stores (LangChain, LlamaIndex, LangGraph, Haystack and Semantic Kernel) need a direct or session-mode
  connection (`RECEIPTDB_DIRECT_DSN`),
  and RDS Proxy is untested (PgBouncer is) ([ops/postgres.md](ops/postgres.md#connection-poolers)).
- **Behind a pooler, a replica that only searches notices a failover at its next write or `/ready` probe.** Its
  pooled connections can outlive the failover and go on reading from the old primary, where a retraction made on the
  new one isn't seen. The Helm chart probes `/ready` every 5 s, which bounds it; on VMs or the quick-start kit, have
  the load balancer check `/ready`, not `/health` alone ([ops/postgres.md](ops/postgres.md#high-availability)).
- **A rollout has no drain delay.** On `helm upgrade` pods are replaced one at a time with no unavailable replica, but
  a pod being stopped may still be sent requests for a moment by the Service or an ingress, and it has 60 s
  (`terminationGracePeriodSeconds`) to finish what it runs, while a cascade may take up to `RECEIPTDB_CASCADE_TIMEOUT`
  (600 s). A request or a cascade cut that way applies whole or not at all and can be retried; requests through an
  upgrade haven't been measured.
- **A request holds its gate slot for its duration**, and its pooled connection while it uses the database. Memory extraction (`/v1/memory/add`) and a model-backed grounding check hold no connection while the model answers: they read, call the model, then write, each on a connection of its own. The gate slot is held throughout (bounded by `RECEIPTDB_MODEL_TIMEOUT`).
- **Metrics are per process.** With several server processes, collect `/metrics` from each.
- **`/docs` and `/openapi.json` don't need an API key; `/metrics` needs its own token when the API is authenticated**
  (401 without `RECEIPTDB_METRICS_TOKEN`, unless `RECEIPTDB_METRICS_PUBLIC=1`). Metrics carry counts and
  latencies only (no IDs, URIs or users; tenant names as labels, bounded by `RECEIPTDB_METRICS_TENANTS`), and the docs
  describe the API, not your data: don't expose the API docs outside your network ([ops/monitoring.md](ops/monitoring.md#monitoring-and-safe-defaults)). With the Enterprise explorer served,
  `/docs` and `/redoc` are off and `/openapi.json` needs a key ([enterprise/explorer.md](enterprise/explorer.md)).
- **The explorer's sign-in lives in the browser tab.** The key or SSO token is in the tab's `sessionStorage`, behind a
  Content-Security-Policy without `'unsafe-inline'`, so a script on the page could still read it; a server-side
  session in an `HttpOnly` cookie, which no script can read, isn't built yet. The explorer can't create a
  tenant (that runs DDL: `receipt-ee tenant create`), set a key's label floor (`receipt-ee key create
  --labels-floor`), or show another tenant's dead letters to the deployment (`receipt-ee webhook dead-letters`).
