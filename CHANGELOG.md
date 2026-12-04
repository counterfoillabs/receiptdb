# Changelog

All notable changes to ReceiptDB and ReceiptDB Enterprise. Both share one version number; each is released on its own. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/) under the rules in [docs/stability.md](docs/stability.md#versioning-and-deprecation): a deprecation is
listed under **Deprecated**, naming the thing in backticks, in the release that announces it, one minor or more before
the major that removes it. How releases are made and supported is [docs/releases.md](docs/releases.md).

## [Unreleased]

### Added
- `receiptdb_statements_deallocations_total`: `pg_stat_statements`' deallocation passes since its last reset (each
  drops about 5% of `pg_stat_statements.max`; the whole database server's count), read once a minute by the server's
  database watch wherever the extension is installed in ReceiptDB's database; rising, `pg_stat_statements.max` is too
  small. Each tenant's schema adds its own entries, and the sizing for tenants is in
  [docs/ops/scaling.md](docs/ops/scaling.md#sizing).
- **(Enterprise)** The server's start and `receipt config check` warn when `pg_stat_statements.max` is under a
  provisional estimate of what the default schema and the tenants take, and a tenant's creation warns once, when it
  crosses it; `receipt config check` prints the setting with the advised size.

### Changed
- **The server builds the search index by itself by default** (`RECEIPTDB_AUTO_INDEX` is now `on`; it was `off`):
  once a ledger has 5,000 vectors and no index, at startup or after a search, it builds the index in the background,
  concurrently with traffic, every tenant's ledger included. Every ReceiptDB build (the server's, `POST
  /v1/ann-index`'s, `receipt index build`'s and so the Helm job's, `receipt index prune`'s rebuild and a model
  cutover's) runs one at a time in the database, whatever the workers and replicas, each with the memory its graph
  needs, up to the larger of `RECEIPTDB_INDEX_BUILD_MEMORY_MB` (2 GB by default) and the server's
  `maintenance_work_mem`: a ledger waiting for the turn reads `queued` in `/v1/status`, and `receipt index build`
  says it waits. A ledger whose automatic build failed is tried again a minute later at the earliest, doubling to
  about an hour, with the failure and the next try in `/v1/status` (`ann_index.last_failure`). To keep choosing when
  builds run (`receipt index build`, the Helm job), set `RECEIPTDB_AUTO_INDEX=off`; the server then only warns, as
  before ([docs/ops/scaling.md](docs/ops/scaling.md#the-search-index)).
- `GET /v1/status` costs the same at any size: past 16 MB of records or vectors, it serves the exact counts a
  background count took (`counts: "cached"`, `counted_at`, `counts_age_s`), refreshed at most every
  `RECEIPTDB_STATUS_COUNTS_INTERVAL` (300 s) while status is polled, by `RECEIPTDB_STATUS_COUNTS_WORKERS` (1) per
  process with their own timeouts, a failure reported in `counts_error`;
  until a ledger's first count is in, `counts` is `pending` with the planner's estimates. Smaller ledgers are still
  counted by each call, `receipt status` always is, and `/ready` counts nothing (at 10M chunks a status call took
  4 s; [docs/ops/monitoring.md](docs/ops/monitoring.md)).
- **Search reads only live data: the server takes what is no longer active out of what search reads, in the
  background.** Keyword and hybrid search read the full-text entries of every retracted, superseded, stale or held
  passage and filtered them out, and an exact vector search read every vector, so what a search read grew with the
  retraction history, not the live data. A few seconds after a status change, and at most once every
  `RECEIPTDB_SEARCH_RETIRE_INTERVAL` (300 s; `0` turns it off) a ledger, the server moves such passages out of the
  full-text index current search reads, into one only point-in-time search adds, and marks such vectors retired when
  their model has no index, so an exact search skips them; nothing is rebuilt, and a vector index is still pruned by
  `receipt index prune`, which now does both (`Ledger.retire_for_search()`, `--full` to check every passage). A run
  reads the status changes since the last one, waits for any still uncommitted, and once a day
  (`RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL`) checks every live passage; it uses one direct connection a process. Status
  changes stay HOT updates and search results don't change. Migrations 0038 to 0041 (schema version 41): a column with
  a constant default, the live full-text index built anew under a SHARE lock on `records` (writes to `records` wait,
  reads don't), the old index dropped in a migration of its own, and an index of the live vectors
  ([upgrading](docs/ops/upgrading.md#coming-from-100-rc1)). A migration step that PostgreSQL ends to break a deadlock
  now gives way and tries again, as one that waits too long for a lock does.
- **A search-index build asks for the memory its graph really needs**: pgvector's own allocation for the vectors
  the index holds (retired ones left out), plus 5% and 64 MB, where the old estimate fell short of it at 384
  dimensions, and never more than that need, even when the server's `maintenance_work_mem` is higher (a parallel
  build reserves all it is given in `/dev/shm`); `RECEIPTDB_INDEX_BUILD_MEMORY_MB` or the server's setting, whichever
  is larger, still bounds it. A build that won't fit in memory is said before it starts, pgvector's notice that it
  left memory is captured, and the index's last build is recorded in `ann_index.build` (`/v1/status`, `/ready`,
  `receipt index status` and the support bundle). A parallel build short of `/dev/shm` (SQLSTATE 53100 from
  shared memory only, never a full disk or the lock table) is retried on one core as before, now with how much it
  lacked and how to give it, and recorded (`serial_retry`); memory refused by a limit is not retried. `receipt index
  build --dry-run` prints a build's plan without building, and `--probe` asks the server for that memory
  ([docs/ops/scaling.md](docs/ops/scaling.md#the-search-index)).
- **The same corpus's build asks for more memory than under 1.0.0-rc.1**: about 15 to 21% more at 384 dimensions and
  about half again at 64, still bounded by the larger of `RECEIPTDB_INDEX_BUILD_MEMORY_MB` (2,048 MB by default) and
  the server's `maintenance_work_mem`. A 1 GB `/dev/shm` now sends a parallel build to one core from about 552,000
  vectors (384 dimensions) instead of 670,000. With `RECEIPTDB_AUTO_INDEX` on (now the default), a large ledger with
  no index starts such a build soon after the upgraded server starts: size the host for it, lower `RECEIPTDB_INDEX_BUILD_MEMORY_MB`,
  or set `RECEIPTDB_AUTO_INDEX=off` ([upgrade note](docs/ops/upgrading.md#coming-from-100-rc1)).
- A refusal before the caller is known (a wrong or removed key, no key) is recorded as an `access_denied` event within
  its client address's limit and its key ID's (when one is presented) as well as the schema's: each records a burst of
  `RECEIPTDB_DENIALS_PER_MINUTE` and then at most one event a minute, each event carrying the exact count of that
  address's denials it didn't record (`suppressed`). One stale client calling every second recorded up to 86,400
  events a day a process, and changing the key ID on each request earns no new burst. The server's log says when a
  schema's denials start being suppressed, then at most once a minute how many it counted, and the last count after a
  quiet minute or at shutdown, where it warned once a second.
- A `/metrics` scrape no longer queries the database: each process samples its operational metrics on a thread and
  one direct connection of its own, every 10 s while it is scraped and not at all when it isn't, and a scrape serves
  the last sample at once. `receiptdb_metrics_sample_age_seconds` says how old it is,
  `receiptdb_metrics_sample_overdue_seconds` how far the sampler is behind, and
  `receiptdb_metrics_sample_failures_total` counts the samples that failed; the Helm chart's
  `ReceiptDBMetricsSampleStale` alerts on a sampler stuck for over 4 minutes
  ([docs/ops/monitoring.md](docs/ops/monitoring.md)).
- Vector search for a caller who can read little scales with the corpus: filter-first, exact, under 0.2% of the
  model's vectors, at least 5,000 readable embeddings and at most 20,000 (`RECEIPTDB_SEARCH_SELECTIVE_SHARE`,
  `RECEIPTDB_SEARCH_SELECTIVE_MAX`); through the index, a caller whose access or filters leave rows out is scanned
  in relaxed order and their results re-ranked by exact distance (higher recall than strict order for restricted
  callers, for a few milliseconds); an indexed search plans no Memoize node
  (`RECEIPTDB_SEARCH_MEMOIZE`, off)
  ([docs/ops/scaling.md](docs/ops/scaling.md#the-search-index)).

### Performance
- The first start after `RECEIPTDB_SUBJECT_SECRET` is set, or after a rotation, finds the stored hashes to convert on
  indexes instead of reading every record twice: 27 s at 20.5 million records before, now the rows to convert and the
  sources. Migration 0042 adds a small partial index over the records that can hold such a hash (tombstones and
  dismissals), built in one pass over `records` while writes wait.
- The search index ReceiptDB builds by itself below 500,000 vectors uses `ef_construction=128` (was pgvector's
  default, 64): on clustered corpora a graph built at 64 lost recall as it grew (0.78 of the true top 10 at 200k
  vectors, against 0.89 at 128); on real embeddings 128 recalls as 256 does (within a point at 500k) and 256 ingests about a third fewer rows a second, and
  `--ef-construction 256` remains for clustered or difficult data; `m` and the search breadth are unchanged, an index already built keeps its graph until `receipt index build --rebuild`, and `--ef-construction`
  still overrides it ([docs/ops/scaling.md](docs/ops/scaling.md#the-search-index)).

### Deprecated
- Nothing is deprecated.

### Fixed
- A point-in-time keyword or hybrid search finds a passage retracted since by a word only it carries: each word is
  weighed over the passages active at that moment, not those active now, so the word is no longer dropped from the
  query, and a replay ranks as a search at that moment would have; the same moment always weighs the same. Migration
  0043 keeps hourly checkpoints of those counts, which the server writes in the background (and `receipt index
  checkpoints`, new, for a ledger no server runs against), indexes the status history by time for them, and makes every
  status change carry `status_changed_at` (locks: `records` in SHARE ROW EXCLUSIVE mode for the moment of a trigger's
  creation, then `status_history` in SHARE mode while the index builds: writes wait, reads don't). Until a moment has a
  checkpoint near it, a replay of a large ledger answers 503 `ReplayNotReady` with `Retry-After`.
- **The change feed's positions carry on after an archive that takes every event.** `receipt archive-events` on a
  ledger with no event younger than the 183-day floor removed every event, and the feed's internal positions started
  again at 1. Cursors are event IDs, so a `GET /v1/events` poller or a webhook endpoint missed nothing; a consumer
  still holding a cursor that a restore had lost (`feed_fork`) was served nothing until the feed passed the fork's
  position again. Migration 0037 (schema version 37; 1.0.0-rc.1's is 36, and `receipt migrate` or the server's start
  applies it: two statement triggers on `events` and three functions, no table rewritten or scanned) keeps the
  highest position archived, and a ledger already archived this way serves such a cursor every remaining event.
- A command whose optional extra isn't installed (`receipt serve`, `receipt mcp`, or `RECEIPTDB_SCAN=pii` or
  `prompt-guard` without its extra or spaCy model) now ends in a one-line error naming what to install, instead of a
  traceback.
- A replica of the release before keeps serving through a rolling upgrade whose migration adds a column: the
  statements that read whole rows name their columns, and a statement prepared before the column was added is
  prepared again and sent once more, logged once per connection, where it answered 500 until the replica restarted.
  An upgrade from 1.0.0-rc.1, which lacks this, stops its replicas first
  ([docs/ops/upgrading.md](docs/ops/upgrading.md#coming-from-100-rc1)).
- **Enterprise: an idle audit chain costs no reads.** The chainer's round in a ledger whose history predates the chain
  re-read every such event each second until the ledger's next write; the chain now records the feed position it has
  passed. A ledger whose feed positions restarted under an archive before migration 0037 had events the chain never
  reached: the upgrade (Enterprise migration `audit_chain` 0007, applied by `receipt migrate` or the server's start)
  chains them, and the round now reports such a ledger by name. A ledger schema renamed, or restored beside its
  original under another name, is re-pinned at the next start or `receipt migrate`; until then its chain's round
  refuses to run, naming both schemas.
- **Enterprise: idle tenants no longer cost the chainer a round each second.** Each pass of the server's chainer asks
  which ledgers have new events, 25 ledgers a statement, and appends only in those; every ledger still gets a round
  at least every five minutes (`receiptdb_chain_sweep_chained_total` counts what such a round found). A ledger held by
  another transaction's lock costs the others at most two seconds a pass. A ledger not yet upgraded to `audit_chain`
  0007 (a rolling upgrade) gets a round every pass as before.
- The incarnation watch no longer skips a batch of ledgers when one of them is dropped mid-batch: the batch is forked
  again one ledger at a time, so the others' change feeds are forked on that pass, not at their next write or read.

## [1.0.0-rc.1] — 2026-12-04

The first release candidate of ReceiptDB 1.0.0, the first supported release: everything below is what 1.0 does.
Features marked **(Enterprise)** are in ReceiptDB Enterprise, under a commercial licence; everything else is in the
Community edition. This candidate is the Community edition's, for evaluation: Enterprise's first 1.0 release follows
1.0.0 ([docs/releases.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/releases.md#release-candidates)).

### Security

- Every change to the code, the dependencies and the images is scanned (Semgrep, pip-audit, Trivy and a secret scan),
  the HTTP API is scanned with OWASP ZAP, and the images install from a lockfile, with an SBOM and SLSA build
  provenance on each release image; each Community release image and Helm chart is signed with Sigstore's keyless
  signing ([docs/verifying-releases.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/verifying-releases.md)).
- Every response carries `X-Content-Type-Options: nosniff`.
- A request takes its turn (a database connection) only once its whole body has arrived, so a client that sends its
  body slowly or never finishes it holds none: `RECEIPTDB_BODY_TIMEOUT` (60 s, then 408), `RECEIPTDB_BODY_BUFFERS`
  (128 bodies arriving at once in a process) and `RECEIPTDB_BODY_BUFFER_BYTES` (128 MiB a process); past a bound the
  client address holding the most gives way first ([docs/configuration.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/configuration.md)).
- The lifecycle requests (retract, supersede, quarantine, erase and the parts routes), a search `policy` and the
  bodies that carry one (search, memory search and the cache lookup) refuse a field they don't know with a 422 that
  names it, so a misspelt `dry_run` never commits and a misspelt filter never searches unfiltered
  ([docs/versioning.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/versioning.md)).
- A server with no API key and no Enterprise authentication answers only for its loopback names
  (`RECEIPTDB_ALLOWED_HOSTS`; 421 for any other `Host`) and refuses a state-changing request another site's page
  sent (403), so a browser on the same machine can't be used to call it.
- Every outbound call (webhooks, the SIEM, span and lineage sinks, scanners, models and embedders; Enterprise's
  connectors and authorization engines) is bounded in size and time: its answer is read to a cap within one deadline
  for the whole call ([docs/ops/security.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/ops/security.md)).
- Both clients send an ID as one percent-encoded path segment and refuse a principal that holds a comma; the
  TypeScript client doesn't follow redirects.
- An answer's text (`POST /v1/answers`, `POST /v1/followups/{answer_id}/reanswer`, `POST /v1/cache/store`, the MCP
  tool `record_answer`) is at most 250,000 characters (422 beyond; a tool error), and a re-answer's word diff stays
  linear in the answers' length: a differing stretch too costly to align word by word is reported as one removal and
  one addition.
- pypdf 6.21.4 in the `pdf` extra and both images (seven denial-of-service advisories fixed upstream).
- Both images on a Debian base with apt 3.0.4 (CVE-2026-109518).
- Both images take Debian's security updates when they are built, so `zlib1g` (CVE-2026-85091) and `libzstd1`
  (CVE-2026-124851) ship at their fixed versions.
- The TypeScript client trims a `baseUrl`'s trailing slashes without a regular expression that slowed on a long run
  of them, and the SIEM's TLS connection states TLS 1.2 as its minimum (the default already).

### Added

- **A receipt on every record.** Every chunk, embedding, memory, summary and answer is stored with what it was
  derived from, the transform or model that made it, and the labels it inherited; its ID is a hash of its content.
  `explain` shows the full derivation tree behind any answer.
- **Labels that follow the data.** Trust, licence, personal-data, AI-generated, validity-window, egress and reader
  labels flow from sources to everything derived from them, fail-closed: a derived record is never more trusted,
  less restricted or readable by more people than its least favourable input. A relabel of a source reaches
  everything built from it, by URI or by URI prefix. Egress labels reach every model call: a grounding model is sent
  nothing a record's labels don't allow (the answer is checked in the process instead), and a memory write, an
  embedding or an ingest whose labels don't allow the model or the embedder is refused before anything is sent
  ([docs/configuration.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/configuration.md)).
- **Retraction and versions.** Retracting a source retracts everything downstream in one operation, with a dry run
  first; a changed source supersedes its previous version and flags the answers built on it. `rederive` rebuilds a
  summary or memory from its remaining inputs, and `receipt follow-up --reanswer` asks the affected questions again
  and shows only the answers that changed.
- **Erasure with a certificate.** `erase(subject=...)` removes a person's data from every chunk, vector, summary,
  memory and answer derived from it, in any status, and returns a certificate of what was erased and which answers
  had used it. `receipt verify-erasure` checks a certificate against the database as a separate reader. Legal holds
  and retention requirements keep what they name through an erasure and say so on the certificate. A lifecycle
  operation's impact and an erasure certificate carry `seconds`, how long the server took; an erasure's cost follows
  what it reaches, not how long the event log and status history have grown. An erasure repeated after
  the first committed points at it (`already_erased`: its event, its certificate, when and what), so a client whose
  request was cut off learns where it went. `receipt verify-erasure` exits 0 only for a complete erasure, and 3 when
  something is still to do (a held-back completion, a record the detector linked that nobody has confirmed). After a
  restore, `receipt erase --replay` erases again what each saved certificate erased, from the certificates alone. A
  certificate names the ledger that issued it (`ledger`: its schema and the ledger's ID, inside the digest), so a
  replay in the wrong tenant or schema is refused and `receipt verify-erasure` reports it as a problem; the ID decides,
  so a ledger restored under another schema name needs no override, and `receipt ledger new-id` gives a copied ledger
  an ID of its own. `receipt erase` keeps each certificate (`erasure-<its ID>.json` in `RECEIPTDB_CERTIFICATE_DIR`, the
  current directory by default; `off` writes none), since the replay needs every one.
- **Audit.** `receipt audit` and `GET /v1/audit/answers` export one receipt per answer as JSON Lines: the question,
  the asker, the model, the passages and source versions, and the answer's status since. `receipt verify-receipt`
  (and `receiptdb.verify.verify_receipt`) checks a saved receipt against the database by recomputing its content
  hashes, down to the sources it names, and names the reason when it can't verify one (a record erased or sealed,
  an answer not in this ledger, a source moved to another URI); a source keeps the version tag it was written with,
  so a tagged source re-hashes from its text. Grounding checks record whether each answer is supported by what it cites.
- **Search that applies the labels.** Vector, keyword and hybrid search with every access, trust, licence and egress
  rule enforced inside the HNSW index scan, complete results for a caller who can read very little (a read made as
  someone, by `principals` or `user`, reads as what they come to: an empty `principals` reads as nobody, what
  everyone may read, and only a read with neither is the key's own), point-in-time
  retrieval, and a safe migration to a new embedding model (a shadow index, then an atomic cutover). Writes and
  searches take few round trips (an indexed search sends its settings and statement in one pipeline and runs under one
  generic plan, both on by default: `RECEIPTDB_SEARCH_FEWER_MESSAGES`, `RECEIPTDB_SEARCH_GENERIC_PLAN`; 21 to 27% more
  searches a second on an 8-vCPU server, about 40% more on a 32-vCPU one), batch writes do their vector work in numpy, a
  relabel or retraction of a large graph runs in bounded batches inside the database, and an index's graph and search
  breadth follow the corpus's size ([docs/benchmarks.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/benchmarks.md)). Hits at equal distances come back in
  one order whatever plan Postgres chooses, so the same search over the same data returns the same hits (an exact
  search orders them by the embedding's ID, an indexed one by the index's order:
  [docs/ops/scaling.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/ops/scaling.md#the-search-index)). A hybrid search's keyword half is
  planned for its terms on every run, never prepared under a cached plan that can't see them
  (on a direct or session-pooled connection too). Behind a transaction-mode pooler
  (`RECEIPTDB_POOLER=transaction`) a search opens no transaction of its own, so a warm indexed search is one round trip
  there too, and with a pooler that tracks prepared statements (PgBouncer 1.22 or later, `max_prepared_statements`
  above 0) `RECEIPTDB_POOLER_PREPARED=on` keeps the search prepared under its generic plan (off by default; a pooler
  that loses a prepared statement turns prepares off for the process, logged once); for a pooler that mishandles
  pipelined statements, `RECEIPTDB_SEARCH_IMPLICIT=off` gives searches a
  transaction again and `RECEIPTDB_SEARCH_FEWER_MESSAGES=off` stops the pipelining
  ([docs/ops/postgres.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/ops/postgres.md#connection-poolers)).
- **An answer cache and approved answers** that serve a cached answer only while every source behind it is valid
  and readable by the caller.
- **Agent memory with provenance.** A Mem0-style API (`ReceiptMemory`, `/v1/memory`): updates supersede, a lower-trust
  source can't overwrite a more trusted memory, and `forget(user)` erases one user with a certificate.
- **Content safety.** Scanners screen each new source (heuristics, a model, Prompt Guard 2, Lakera Guard or an HTTP
  service of your own) and quarantine what they flag with everything later derived from it; `RECEIPTDB_SCAN=pii`
  finds personal data a writer didn't declare, with Microsoft Presidio or a built-in engine that needs no model and no
  extra service (`RECEIPTDB_PII_ENGINE=patterns`: email addresses, phone numbers, card numbers, IBANs and the US and UK
  national identifiers you name). The MCP `search` tool has an operator-set trust floor
  (`RECEIPTDB_MCP_MIN_TRUST`).
- **Interfaces.** The Python library, an HTTP API with typed responses on its stable routes, the `receipt` command
  line, a TypeScript client (Node 22 or later), an MCP server for agents, and stores for LangChain, LlamaIndex,
  LangGraph, Haystack and Semantic Kernel. `RECEIPTDB_CORS_ORIGINS` lets a browser page call the API.
- **Bring what you have.** `receipt import` reads a Pinecone, Weaviate, Qdrant or Chroma collection, an Elasticsearch
  or OpenSearch index, or a pgvector table, with access and data subjects per point; `receipt ingest` re-indexes a
  folder idempotently, skips a symbolic link that leads out of the folder and a file with more than one name (a hard
  link; `--follow-hard-links` reads it), and with `--prune` retracts only what is gone, never a file it couldn't read.
- **Integrations.** A change feed and signed webhooks (Standard Webhooks; a batch sent again after a crash, a lost
  connection or a failover is the same batch under the same `webhook-id`, and a server that lost the database or its
  synchronous standby sends nothing more), the audit log in a SIEM (Splunk HEC,
  OpenTelemetry, syslog), lineage through OpenLineage, answer spans to Langfuse and Phoenix, and a data-subject-request
  target for OneTrust and Transcend.
- **Operations.** A Docker Compose quick-start kit (`deploy/quickstart/`, the Community image by default; Enterprise
  is one setting), container images (with no `pip`: packages go into `/app/.venv` with uv) and a Helm chart, published
  with each release (`helm install receiptdb oci://ghcr.io/counterfoillabs/charts/receiptdb --version <version>`), whose
  containers run under the `restricted` Pod Security Standard (`seccompProfile: RuntimeDefault`), `receipt migrate`
  ahead of a rollout (the chart runs it in an init container; each migration in its own transaction, waiting at most
  2 s for a lock before giving way to traffic), a rolling-upgrade window, a deployment-wide bound on how many large
  cascades run at once (`RECEIPTDB_CASCADE_SLOTS`; one refused answers 503 with a time to retry), recovery within
  about a second of the database returning after an outage or failover (meanwhile each background task logs one warning
  that the database went away and retries, not an error a second), connections that reach only a primary (a DSN
  that reaches a standby or a read-only database is refused and retried, and a multi-host DSN finds the primary) within
  a bounded time (a 5 s connect timeout, and a statement to a host that stopped answering cut after 2 minutes),
  synchronous replication as the supported HA configuration (the server, `receipt config check`, `/v1/status` and a
  gauge say when the database isn't using it), a change feed that forks itself after a crash, failover, restore or PostgreSQL restart so
  no event ID is handed out twice, and says so in the default feed (`feed_fork`), every lifecycle operation applied whole or not
  at all with its connection cut, per-caller rate limits and a failed-authentication throttle, API key rotation
  without downtime (`RECEIPTDB_API_KEY_PREVIOUS`), Prometheus metrics (`/metrics` needs its token when the API is authenticated; a tenant is labelled by its name; the backlog gauges read the
  feed index whatever the table's statistics or physical order, so a scrape costs what is pending, not the event log) and
  alerts, a runbook for each alert, a support
  bundle (`receipt support-bundle`), `receipt config check`, and a start line from `receipt serve` with the version and
  edition. `/v1/status` reports the search index (`ann_index`: its `state`, `building` while a build or a
  rebuild runs, `leftover` when a stopped rebuild left an index for the next build to clear). The chart requires
  `RECEIPTDB_SUBJECT_SECRET` by default (`requireSubjectSecret`), runs the image by digest when `image.digest` names one, builds
  the index in a Job per revision that `helm upgrade --wait` doesn't wait for (stopped after
  `indexJob.activeDeadlineSeconds`), mounts no service-account token and gives every container a read-only root. Nothing leaves your network unless a setting names a
  destination; there is no telemetry.
- **Stability and policy.** Every route, command, client method, adapter and MCP tool is marked stable, beta or
  experimental; the stable routes' OpenAPI document is frozen and checked ([docs/stability.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/stability.md));
  lists page by cursor (`after`, and the `next_after` each page returns), the answer audit (`GET /v1/audit/answers`,
  newest first with `order=desc`) and approved answers (`GET /v1/approvals`) among them, and the records list leaves
  kinds out on the server (`exclude_kind=chunk,part,embedding`: the documents and what was made from them, read
  through an index of their own, so a connector's thousands of chunks don't slow the page);
  the release, support and deprecation policies ([docs/releases.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/releases.md),
  [docs/versioning.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/versioning.md)); a security policy and disclosure process ([SECURITY.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/SECURITY.md)) and a
  threat model ([docs/security.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/security.md)).
- **A first look.** `make demo` runs a fictional company's assistant offline with no key: an answer and its receipt,
  access, a changed policy, an erasure checked independently, a receipt verified later, the integration as a diff
  ([docs/demo.md](https://github.com/counterfoillabs/receiptdb/blob/v1.0.0-rc.1/docs/demo.md)); `make demo-web` runs the same story as a live web page on 127.0.0.1 in seven steps
  (it adds a poisoned source, held at the door), the assistant beside the lineage graph ReceiptDB recorded, each change
  caused by the presenter and checked by the operator's commands, with a plain vector store's deletion shown alongside
  (the `demo` extra) and an evidence pack of the session to download; a worked example and use-case pages beside it.
- **(Enterprise)** Tenants, each in its own schema, with scoped and bound API keys, quotas and usage metering; SCIM
  from Okta or Entra ID and OIDC single sign-on; groups and document readers from SpiceDB or OpenFGA; connectors that
  sync content and permissions from SharePoint and OneDrive, Google Drive, Confluence, Slack, object storage (S3, GCS,
  Azure Blob) and the filesystem, change-driven (`--watch`), with a live permission recheck at the source and a
  limit on what one sync may retract;
  crypto-shredding with keys in AWS KMS, Google Cloud KMS, Azure Key Vault or HashiCorp Vault, and a separate key
  store so erased text stays unreadable after a restore (an erasure destroys the key before it commits, and fails with
  nothing erased when the key store doesn't answer within 5 s; a restore never serves the sealed vectors of a person
  erased after it; after a crash, failover or restore every server notices the new database within 5 s, even with
  nobody searching, and rebuilds every ledger's sealed search copy at once, smallest first, a conversion the crash cut short included; a key store restored to an
  earlier point than the ledger is caught: what it can't open is left out of search and reported as unavailable, and a
  write that would create a key again is refused until the right key store is back); a hash-chained audit log with signed anchors, signed certificates and
  exports; EU AI Act and FINRA reports (the FINRA one is titled "GenAI supervision report (FINRA RN 24-09)", after what the notice covers); and the provenance explorer.

## [0.6.0] — 2026-10-05

Releases before 1.0.0 were private previews, 0.1.0 to 0.6.0 (2026-09-28 to 2026-10-05); 1.0.0 is the first supported
release.

[Unreleased]: https://github.com/counterfoillabs/receiptdb/compare/v1.0.0-rc.1...HEAD
[1.0.0-rc.1]: https://github.com/counterfoillabs/receiptdb/releases/tag/v1.0.0-rc.1
