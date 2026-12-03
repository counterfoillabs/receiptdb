# Sizing and the search index

For operators sizing a deployment: how many API processes and connections, what Postgres needs, and the search index
that keeps filtered search fast as the corpus grows. The figures come from [the benchmarks](../benchmarks.md).

## Sizing

From the benchmarks in [benchmarks.md](../benchmarks.md): 8-vCPU servers with Postgres on its own server, raw results in `bench/results/`.

- **Build the search index** (below). Without one, search is exact and slows down as the corpus grows; with it, filtered search at 1M chunks on an 8-vCPU database server finds 99.6–99.7% of the true top 10 in 5–6 ms (0.996 to 0.997 over three builds at the breadth ReceiptDB keeps from 500k vectors, 2026-11-04: [benchmarks.md](../benchmarks.md), "On 8 vCPUs at `ef_construction=256`").
- **API processes:** run one per vCPU (hardware thread), never more: on a 32-vCPU server 32 processes served 13,233 searches/s against 8,314 at 16 in one run, and 40 served 5–6% less ([benchmarks.md](../benchmarks.md), "Throughput on 32 vCPUs"). Start them with `receipt serve --workers N` (or `RECEIPTDB_WORKERS=N` for the images), or one per container with replicas. `receipt serve` pins each worker to its own core of the CPUs it was given (`RECEIPTDB_PIN_CORES`, 1 by default; shared round-robin when workers outnumber cores) (`RECEIPTDB_PIN_WORKERS`): on a large VM a thread hand-off across all its cores costs far more than within a few. It leaves a one-core set alone, and a container under a CPU quota with no cpuset (a shared host, where every replica would start at CPU 0); `receipt config check` prints what it would pin, and `/v1/status` says what the worker that answered got. Turn it off for several servers or other busy processes on one host without cpusets, or where you set affinity yourself. A bare `uvicorn --factory receiptdb.server:create_app --workers N` runs the same app without pinning. On an 8-vCPU API server, 8 processes served 2,302 filtered searches/s on default Postgres and 2,051 tuned, at a 28 ms median tuned, and 1,130–1,240 one-chunk writes/s ([benchmarks.md](../benchmarks.md), the two-machine re-measure of 2026-10-31). The API uses about 2.6 to 3.6 ms of CPU per search request on an 8-vCPU server with the search switches off. On 32 vCPUs with them on (their default), a search took 2.3 ms of API CPU and 0.95 ms of database CPU at 13,605 searches/s: for vector search the database host needs about 40% of the API's cores ([benchmarks.md](../benchmarks.md), "Throughput on 32 vCPUs").
- **Connections:** each process holds a pool of `RECEIPTDB_POOL_SIZE` connections (default 10) and serves that many requests at once. Size Postgres `max_connections` for **workers × pool size × replicas**, plus a margin for the CLI, jobs and background builds: two replicas of four workers with the default pool need 80 connections, so `max_connections = 100` at least (the default). **The pool's size:** keep the default of 10 unless you have measured another on your own load. With pinned workers (the default on Linux) a pool of 10 served search best, 462 searches a second for one worker against 446 at a pool of 4, while one-at-a-time writes peaked at 4, about 11% better than at 10 (`bench/results/2026-10-31-4e17626-pool-pinning-grid/`). With pinning off on a 32-vCPU server, a pool of 4 against 10 gave +4% and +12% on search at one and two workers and +19% and +18% on writes (the same folder, the `off-pipeoff` runs). So under a CPU limit with pinning off (a container quota leaves workers unpinned), measure 4 against 10 (`RECEIPTDB_POOL_SIZE`) on your load before choosing. A smaller pool also serves fewer requests at once, so a burst of slow requests reaches `RECEIPTDB_POOL_TIMEOUT`'s 503 sooner. With webhooks configured, each replica
  adds one direct connection for the webhook scheduler and up to `RECEIPTDB_WEBHOOK_WORKERS` (4) for delivery, opened as
  they first have work. Beyond a few hundred, put a pooler in front ([Connection poolers](postgres.md#connection-poolers): session mode needs no configuration; transaction mode takes `RECEIPTDB_POOLER=transaction`).
- **Round trips:** a write is one to a dozen statements (`tests/test_round_trips.py` keeps each endpoint within its budget), so at 0.3 ms per round trip to a database on another machine, a one-chunk write costs about 2 ms of latency and a batch of 50 about 3 ms. Batch through `put_sources` (`/v1/sources/batch`), `derive_many` and `/v1/embeddings` where you can.
- **Postgres settings:** the defaults work; tuning for the machine (`bench/tuning.md`: shared buffers at about a quarter of RAM, `maintenance_work_mem`, parallel workers, WAL) cut search latency at 1M chunks by 39 to 46% (p50 6.6 → 4.0 ms for a caller who reads everything, 26.1 → 14.1 ms for one who reads 1%: [benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)). Keep `fsync` and `synchronous_commit` on. A sustained write-heavy load on the default `max_wal_size` (1GB) checkpoints far more often than `checkpoint_timeout` asks, and Postgres logs that checkpoints are occurring too frequently: raise `max_wal_size` for it (`bench/tuning.md` sets 8GB).
- **If you retract, supersede or quarantine large documents often:** `ALTER TABLE records SET (fillfactor = 50)`.
  A status change can then be written in place, without touching `records`' indexes, for every row of a page,
  so a large cascade does less work. The cost is
  space: the `records` table about doubles (its indexes and the vectors don't). It applies to pages written
  from then on; `VACUUM FULL records` (an exclusive lock) or pg_repack applies it to existing ones.
- **Storage:** about 3.6 KB per chunk at 384 dimensions, 3.6 GB for 1M chunks (3,556 bytes a chunk: vectors with the index 2,175, records 1,131, edges 249; [benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax), "The provenance tax"). Vector storage scales linearly with dimension.
- **Memory:** keep the HNSW index for the active model in RAM for predictable latency (`shared_buffers` + OS cache ≥ index size).
- **Writes:** batch writes (`derive_many`, the framework adapters) sustain about 4,100–4,400 chunks/s per writer; one-at-a-time writes are about 206–298 chunks/s when Postgres is on another machine ([benchmarks.md](../benchmarks.md#ingest-and-retraction)), because each makes several round trips.
- **After a large bulk load:** batch writes merge the access index's pending list (`records_acl_principals_idx`) as they end, but a merge never compacts it: after one merge of a whole 1M-chunk load it measured 25 MB against 21 MB built entry by entry, and restricted callers' filter-first searches 8 to 12% slower. `REINDEX INDEX CONCURRENTLY records_acl_principals_idx` (searches and writes go on) rebuilds it compact. The shape the batch writer's per-batch merges leave is not yet measured.
- **Large cascades:** retracting, superseding, quarantining, erasing or relabelling a document with millions of derived records runs in one transaction under `RECEIPTDB_CASCADE_TIMEOUT` (600 s): two million derived records took 100–108 s to retract and 219–224 s to relabel on a separate 8-vCPU database server ([benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)), so a retract of ten million fits the ceiling (565 s) and a relabel reaches it at about 4.5 million. The process running it holds counts and a batch of about 20,000 records, not the whole cascade: a relabel of more than 20,000 derived records is staged in the database and recomputed there in batches, unless `RECEIPTDB_RELABEL_INLINE` is raised, when one of up to that many is labelled in memory if one of the process's `RECEIPTDB_RELABEL_INLINE_SLOTS` (1) is free: a process holds at worst the setting × the slots descendants' labels in memory, and a host that times `RECEIPTDB_WORKERS`, which `receipt config check` states. At most `RECEIPTDB_CASCADE_SLOTS` (4) cascades of more than 20,000 records run against the database at once, whatever the processes and replicas (set it the same on each, and below `RECEIPTDB_POOL_SIZE`); one more is refused at once with nothing changed, 503 `CascadeBusy` with a `Retry-After` of 5 to 60 s, which the CLI waits out, and `/v1/status`'s `cascades` shows how many hold a slot. Writes to those records wait for it. While it runs, the log says every 10 seconds how many records it has changed and how many at least remain, and `receiptdb_cascade_in_progress_records{op}` shows the count; both return to silence and 0 when it commits or rolls back. Over the ceiling it rolls back with a 504 and nothing changed; if writes keep deriving from the records it is changing, it gives up after 20 passes with a 409 (retry when the ingest pauses).

## The search index

Vector search uses an HNSW index (pgvector) per embedding model. Without one, search is exact, so it slows down as
the corpus grows (at 1M chunks on default Postgres, 154 ms for a caller who reads everything and about half a second
for one who reads 1%: [benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)).
Building the index is part of setup:

- **`receipt index build`** builds it for the active model, choosing the parameters from the corpus
  size (`m=24, ef_construction=256` and `ef_search=400` at 500k vectors and above; `--m`,
  `--ef-construction`, `--ef-search`, `--maintenance-work-mem 2GB` and `--parallel-workers` override them;
  `--ef-search` is the lever for recall: [benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)). It's safe
  to re-run: a ready index is left alone, and a build already running elsewhere is waited for.
  `--all-tenants` covers this schema and, with Enterprise, every tenant's ledger; `receipt index status` shows the state.
- **The Helm chart runs it** as a Job at every install and upgrade (`indexJob.enabled`, on by default), which the
  release doesn't wait for, so a long first build never fails `helm upgrade` ([helm.md](helm.md)).
- **`RECEIPTDB_AUTO_INDEX=on`** makes the server build it by itself, in the background, once a ledger
  has 5,000 vectors and no index (checked at startup and after searches). The quick-start kit runs this way.
  It's off by default in production because a build takes time and memory, so operators usually choose when.
- **`POST /v1/ann-index`** starts a build for the caller's ledger (202 while it runs, or while a rebuild started
  elsewhere runs; poll `/v1/status` until `ann_index` is `ready` with `building` and `leftover` both false) and
  `ledger.create_ann_index(model)` does the same from Python. Both refuse a model with no vectors and a
  dimension other than the model's (409 from the API), so no index is built for a name nobody embedded with.

Builds run `CONCURRENTLY`, outside any request: writes and searches keep working meanwhile. Every
build gives itself about the memory its graph needs (`maintenance_work_mem`), up to
`RECEIPTDB_INDEX_BUILD_MEMORY_MB` (2 GB by default; never less than the server's own setting), because
in memory it's several times faster: 1M chunks took 6.1 minutes on default Postgres with this setting (2.6 tuned; both at
the previous `ef_construction=128`, so expect about 45% longer at 256),
and 20.5 minutes at stock Postgres's 64 MB ([benchmarks.md](../benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)). On a small database server, set it below the memory the
server has free. Parallel builds use shared memory (`/dev/shm` in containers); a build that runs short
is retried without parallel workers, and the log says so. One build per model runs at a time across
replicas.

**Search breadth (`ef_search`).** How many candidates an indexed search keeps (`hnsw.ef_search`): it is
stored only when you set it (`--ef-search`, kept across rebuilds and prunes); otherwise each search picks it
from the index's size estimate, 100 below 500k vectors and 400 at 500k and above, and uses it or k, whichever is
larger. So an index built early widens its searches once its corpus passes 500k, without a rebuild. The estimate is
the index's own, which Postgres updates when it next analyzes the vectors table (autoanalyze, after about a tenth of
the table has changed), not at each write; the server logs the change once, and from then a search takes about half
a millisecond longer at 1M vectors (the table below). Wider finds more of the true top 10 and costs latency; narrower the reverse. Measured on
two 8-vCPU servers, tuned Postgres, 16-bit vectors, recall@10 against exact search and the median latency
(`bench/results/2026-10-31-bd69c8e-two-machines-tuned/`; the unfiltered rows from `results-vector-memory.json`, three
builds of each index, their range in brackets; the filtered rows from `results-real.json` and `results-scale.json`,
one build). The 1M rows were built at the previous default, `ef_construction=128`; the two rows after them are the
current default, 256, on a 32-vCPU pair with a slower round trip (recall only) and on three 8-vCPU servers
(`bench/results/2026-11-04-ccx33-three-machines-ab/`, a pair noisier per call than 10-31's):

| Corpus | `ef_search` 40 | 100 | 200 | 400 |
|---|---|---|---|---|
| Real embeddings (18,891 passages), the index alone | 0.969 (0.968–0.970), 0.58 ms | 0.992 (0.990–0.993), 0.80 ms | — | 1.000, 1.70 ms |
| Real embeddings, commercial + verified-only, a whole search | 0.924, 3.17 ms | 0.975, 3.26 ms | — | — |
| 1M clustered chunks, the index alone (`ef_construction=128`) | 0.919 (0.912–0.928), 1.34 ms | 0.957 (0.950–0.968), 1.70 ms | — | 0.984 (0.975–0.992), 2.32 ms |
| 1M clustered chunks, trust and licence filters, a whole search (`ef_construction=128`) | — | 0.980, 3.59 ms | 0.981, 3.71 ms | 0.982, 4.03 ms |
| The same at `ef_construction=256`, two 32-vCPU servers (Hetzner CCX53; three builds, their range in brackets) | — | 0.993 (0.990–0.995); latency on a slower pair: not comparable | 0.997 (0.996–0.997); not comparable | 0.997 (0.996–0.997); not comparable |
| The same at `ef_construction=256`, three 8-vCPU servers (Hetzner CCX33; three builds, their range in brackets) | — | 0.986 (0.972–0.995), 4.86 ms | 0.992 (0.987–0.997), 5.38 ms | 0.997 (0.996–0.997), 5.51 ms |

"The index alone" is a bare pgvector index over a table of the vectors; "a whole search" is `search_vector` with
the access check, the lineage joins and the round trips, so a narrower breadth saves less of it: at 40, 3% of the
search's time on real embeddings for 5 points of filtered recall. That is why the defaults stay 100 and 400. To
trade recall for latency yourself, build with `receipt index build --ef-search N` (`--rebuild` for a ready index), or
set `Ledger.ann_ef_search` on a connection from Python. The graph's parameters (`m`, `ef_construction`) are fixed when the
index is built. At 1M the larger `ef_construction` is the bigger lever: on the same pair of CCX53s, 256 found 0.996–0.997
of the true top 10 at `ef_search=400` over three builds, against 0.981–0.984 at 128, for a build of about 205 s
against 142 s, the same index size (1.2 GB) and about 0.2 ms more a search
(`bench/results/2026-11-03-ccx53/2026-11-03-f75237d-two-machines-tuned/` and `bench/results/2026-11-04-ccx53-three-machines/2026-11-04-3590ea3-three-machines.3-tuned/`).
An index built below 500k vectors keeps `m=16` as the corpus grows past it, and once it has,
`receipt index status`, `receipt index build`, `receipt config check` and `/v1/status` say so (`outgrown`, with the
size it was built at) and name `receipt index build --rebuild`, which picks them again from the corpus's size (about
4 minutes per million vectors on 8 cores, an estimate: 161 s at 128 on an 8-vCPU server, plus the 45% that 256 took
on the CCX53s; concurrently, with memory for the graph and room on disk for a second index
until the swap). An index built at 500k vectors or more by code before 1.0.0 has `m=24, ef_construction=128` and does not
read outgrown: its graph suits its size, at the earlier recall above. `receipt index build --rebuild` builds it again
at 256 when you choose to. An index built with `--m` or `--ef-construction` is your graph and never reads outgrown. Nothing
rebuilds by itself; `RECEIPTDB_AUTO_INDEX` builds only a missing index. Upgrading from a release before 1.0.0: those
builds stored their picked breadth as if it were set, so it stays until the next build, which clears it; a
`--ef-search` you chose then can't be told from the pick, so give it again with the next rebuild (`receipt index
build --rebuild --ef-search N`), which keeps it from then on.

**The search's settings, cached for a second (`RECEIPTDB_SEARCH_FEWER_MESSAGES`).** With the switch on (the default;
`off` restores a read on every search), each API process keeps what an indexed search reads before it runs (the active
model, the index's dimension, its size estimate and so the breadth, a breadth you set, whether the ledger's vectors are
sealed) for up to one second per database, schema and model, so most searches send no statement for them. What this
process changes reaches its own searches as soon as it commits; what another process, replica or the CLI changes, within
that second:

- **A seal** (Enterprise, a ledger's vectors kept sealed so a restore or failover refills them): for up to a second after
  another process seals, a search here can run before it checks that the vectors are ready. The most that can do is
  return fewer hits while the vectors are still being refilled; once the seal is seen, readiness is read on every
  search, live, and a search while they are refilled is refused (503, retry). Never wider access: who may read what is
  checked inside the search's own statement, on every search, and the cache holds no access data.
- **The breadth after an ANALYZE:** the index's size estimate, and with it the corpus-picked breadth (100 or 400,
  above), is read again within a second of the ANALYZE that moved it.
- **A breadth set from the CLI** (`receipt index build --rebuild --ef-search N`, kept as `ann_ef:<model>`): a running
  server's searches take it within a second of the build's commit.
- **Tenants:** a tenant made reads its settings on its first search (a ledger with nothing embedded is never kept, so
  its first embedding is searchable at once); a tenant removed is forgotten at once by the process that removes it, and
  by others within the second (its schema is gone, so their searches of it fail as they would anyway, and a tenant made
  again under the name starts from its own settings).
- **A model cutover:** a search that names the new model reads the active model live, so it never fails for a cached
  old one; a search that still names the old model may run as if that model were active for up to a second (its
  embeddings are stale by then, so it finds few or none) before it is refused as the wrong model.
- **Behind `RECEIPTDB_POOLER=transaction`** the process's own change is forgotten before its request commits, so there
  too a change applies within the second, not later.

**Plan-cache memory (`RECEIPTDB_SEARCH_GENERIC_PLAN`).** With the switch on (the default; `off` gives
the memory back and plans every search again), each connection of the server's pool keeps one prepared search per limit bucket (`k` rounded up to 5, 10, 20,
50, 100, 200, 400 or 800) and filter shape, each holding a generic plan in its database backend: up to
eight plans per filter shape per connection, for every connection (workers × `RECEIPTDB_POOL_SIZE` × replicas) if
every bucket is used; a workload that always asks for the same `k` uses one per shape. A plan's size depends on the
filter shape: read it on your database from a backend's `CachedPlan` memory contexts (`pg_log_backend_memory_contexts`
on a pool connection's process), multiply, and leave that room in the database's memory beside `shared_buffers` and
`work_mem`. Behind a transaction pooler (`RECEIPTDB_POOLER=transaction`) nothing is prepared unless
`RECEIPTDB_POOLER_PREPARED=on`, so without it the server neither gains the plan's saving nor pays this memory; with it,
count the pooler's server connections in place of the pool's.

**Name the model first.** On a new ledger the first embedding any writer sends makes its model the active one, so a
stray request with a wrong or side-index model name would fix the ledger to it until a cutover. Name the model before
anything writes: `receipt embed-model set BAAI/bge-small-en-v1.5` (spelled as `RECEIPTDB_EMBED_MODEL` names one; a
tenant's with `--tenant`, or `Ledger.set_active_model`). Other writers' models then wait in side indexes, and `receipt
embed-model show` (or `receipt status`) says which model is active. Naming the model a ledger already has changes
nothing; another name is taken while nothing is embedded under the active one (a slip corrected: no embedding goes
stale) and refused once something is: that is the cutover below.

**Equal distances.** Passages at the same distance from a query (the same text in two documents embeds to the same
vector) come back in one order, so the same search over the same data gives the same hits, whatever plan Postgres
chooses. An exact search (no index, a caller who reads little, a point-in-time replay) orders them by the embedding's
ID, then the passage's; an indexed search returns them in the index's order, which stays the same until the index or
its search breadth changes (a write, a prune, a rebuild, a breadth that follows the corpus as it grows). Each order is
stable and the two differ: where more passages tie than `k` returns, the ones returned can change when a search moves
from one to the other (an index built, a caller's readable share crossing the point where search filters first). A
keyword search orders them by the passage's ID; a hybrid search merges its two lists, each in its order above, and
settles an equal merged score by the passage's ID.

A model cutover builds the new model's index before switching and drops the old one. The switch itself pauses vector writes (ingest, embeddings) while it marks the old model's embeddings stale, a few seconds per million, so nothing embedded under the old model meanwhile is left behind; if something was, the cutover refuses and `backfill` runs again. Right after the switch the cutover runs one more backfill, for writers that read the old model as active just before it; anything later, the next `backfill` brings over.

**Retracted and superseded vectors.** A retracted or superseded embedding keeps its vector: point-in-time
replay searches what was active at the time, and deriving identical content again restores it. In the
index, though, it's an entry every search has to walk past, and when most entries are dead (a document
re-ingested many times) recall drops.
**`receipt index prune`** (`--all-tenants` for every tenant, `Ledger.prune_index()` from Python) takes
them out: once they are at least `RECEIPTDB_INDEX_PRUNE_SHARE` (10%) of a model's index entries, it marks
their vectors retired and rebuilds the index without them, beside the old one, which search keeps using
until the new one takes over. Below that share it does nothing. Rebuilding beats deleting the entries in
place, which leaves VACUUM to repair the graph: that takes longer than the rebuild and costs recall, where
the rebuild keeps recall and leaves the index smaller by the entries it drops. Run it daily or after large retractions; the Helm chart's `jobs` value has an example
CronJob. It marks in short batches, never waits for a running cascade (it takes those records next time)
and changes no search result. An embedding that becomes active again is back in the index at once; a
point-in-time search runs exactly instead of through the index. `receipt index status --json` (and
`/v1/status`) reports `retired`, `to_retire` and `index_bytes`, and `receipt index build --rebuild`
replaces an index on demand. The new index takes the old one's name in one step, so a rebuild stopped at any
point (a Job's deadline, a killed pod) leaves search on the old index or the new one, never without one; what it
leaves beside it is reported as `leftover` and cleared by the next build.

**What tells you it's missing.** `/v1/status` and `/ready` report `ann_index` (`state`: `none`,
`missing`, `building`, `invalid` or `ready`, and `needed` once the corpus is big enough for it to
matter; `invalid` is a build that failed, or one whose client died before it recorded the index PostgreSQL finished,
and the next build replaces or takes it up; `leftover` is true when a rebuild that was stopped left an index
beside the model's, which nothing searches and every vector write maintains: the next `receipt index build` (no
`--rebuild` needed), `POST /v1/ann-index` or, with `RECEIPTDB_AUTO_INDEX` on, the server itself finishes that
rebuild or drops what it left; `building` is true while a build holds the model's build lock in this database,
with `state` still `ready` during a rebuild or the clearing of a leftover, since search keeps using the index
meanwhile: a client waiting for one to finish polls until `state` is `ready` with `building` and `leftover` both false, not until `ready` alone; for a ready index, `outgrown` once its corpus has passed the size its graph was picked for, with the breadth
in effect). The server logs a warning at startup for a ledger that needs one, and on any exact search
slower than 100 ms. A missing index never makes a replica unready: search still works, only slower.
