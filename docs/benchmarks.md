# Benchmarks

What ReceiptDB costs and how it scales, one table per figure. Each table names the run it comes from: the result
files are in `bench/results/<run>/` (each run's `environment.txt` gives the commit, the machines and the PostgreSQL
settings). Most figures are from `main` at `bd69c8e` (2026-10-31) on 8-vCPU servers; recall at one million chunks at the
current index settings is from runs of 2026-11-04, throughput on 32 vCPUs and the million-event and million-answer
figures from runs of 2026-12-01, and a figure those runs don't measure says which run it is from. The two search
switches are on by default: throughput on 32 vCPUs
ran with them on, the other figures with them off, and the switches' own table, from runs of 2026-11-05, shows what
they add. These show where the costs are and how they scale; they aren't a capacity plan for your data.

## Method

| | |
|---|---|
| Machines | Hetzner Cloud CCX33: 8 dedicated AMD EPYC-Milan vCPUs, 32 GB RAM, NVMe, Ubuntu 22.04. For the 32-vCPU figures, Hetzner Cloud CCX53: 32 dedicated AMD EPYC-Milan vCPUs (16 cores with SMT), 128 GB RAM, Ubuntu 22.04 |
| Topology | **Two machines**, as in production: PostgreSQL on its own server; the API, the benchmarks and the load generator on another, over a private network (about 0.34 ms round trip in the `bd69c8e` run). **Three machines** for the runs from 2026-11-04: the load generator on a third server, so the API has all its cores |
| Database | PostgreSQL 17.11 (17.12 for the 32-vCPU throughput and pooler runs of 2026-11-30 and 2026-12-01) and pgvector 0.8.7 in Docker. **Default** configuration (`shared_buffers = 128MB`, untouched) and **tuned** for the machine (`bench/tuning.md`: 8 GB shared buffers, parallel workers, WAL, `jit` off, huge pages, host networking); `fsync` and `synchronous_commit` on in both. Tables give default / tuned |
| Vectors | 384 dimensions (the size of `bge-small` and `MiniLM`), cosine distance, stored as `halfvec` |
| Synthetic corpus | 20 chunks per source; 30% of sources `low` trust, 20% `cc-by-nc`. **Clustered**: a 1,000-centroid Gaussian mixture, a stand-in for real embeddings |
| Real corpus | SQuAD v1.1: 18,891 Wikipedia paragraphs from 442 articles, `BAAI/bge-small-en-v1.5` embeddings |
| Recall | recall@10 against an exact search over what the caller may read, on 100 to 200 queries, with a 95% interval where given |
| Reproduce | `bench/run-all.sh` runs every benchmark, both configurations, one run at a time with preflight checks and a directory per run. `python -m bench.smoke` is a reduced run that fails on more than 20% worse p50 latency or throughput, or recall more than 0.01 lower, against a stored baseline; it runs nightly in CI |

**How to read them.** Latency is measured from Python, so client overhead is included. Two runs a few hours apart
on the same servers differed by up to 17% (real-embedding search 2.79 → 3.26 ms tuned, 8-process searches 2,228 →
2,051 a second), so read a single-run difference under 10% as noise. Fresh servers of one type differ in what a small
call costs (one chunk written one at a time took 3.1 to 9.6 ms on three pairs with the same network and CPU): figures
made of many small calls compare within a run, and batched or CPU-bound figures (batch ingest, the API at 8 processes,
index builds, cascades) compare across runs.

**An HNSW index is required for production search.** Without one, search is exact and grows with the corpus.
`receipt index build`, the Helm job, the server by itself (`RECEIPTDB_AUTO_INDEX`, on by default) or `POST /v1/ann-index` builds it, concurrently with
traffic; it picks `m=16, ef_construction=128, ef_search=100` below 500k vectors (`ef_construction=64` before 1.0.0:
[ops/scaling.md](ops/scaling.md#the-search-index)) and `m=24, ef_construction=256, ef_search=400` at 500k vectors and above (`ef_construction=128` before
2026-11-04, in the 1M figures below unless they say 256), and `/v1/status` reports whether it's there ([ops/scaling.md](ops/scaling.md#the-search-index)).

## The headline figures, re-measured

`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`.

| Figure | Default / tuned | File |
|---|---|---|
| **Real embeddings** (SQuAD, `ef_search=100`, commercial + verified-only), p50 | 3.19 / **3.26 ms** (recall 0.979 / 0.975) | `results-real.json` |
| Recall at 1M (clustered, trust and licence filters, `ef_search=400`, `ef_construction=128`), recall@10 at p50 | 0.977 at 5.6 ms / 0.982 ±0.014 at 4.0 ms | `results-scale.json` |
| The same settings, a second index build | — / 0.992 ±0.004 at 4.3 ms | `results-scale-m24.json` |
| **Recall at 1M at the current settings** (`m=24, ef_construction=256`; the same filters and breadth; three builds of 200 queries on two CCX53s, `3590ea3`, 2026-11-04), recall@10 at p50 | — / **0.996–0.997 at 5.5–5.7 ms** | `bench/results/2026-11-04-ccx53-three-machines/2026-11-04-3590ea3-three-machines.3-tuned/results-scale.json` |
| **API searches/s**, 8 processes (p95) | 2,302 (50 ms) / **2,051 (52 ms)** | `results-api.json` |
| One-chunk writes/s, 8 processes | 1,240 / 1,130 | `results-api.json` |

- **Recall at 1M at `ef_construction=256`**: by build 0.997, 0.997 and 0.996 (±0.003); at `ef_search=200` 0.996–0.997
  too, and at 100, 0.990–0.995. The same settings on three 8-vCPU servers found the same (below). At 128 on the same
  pair of 32-vCPU servers the day before, 0.981–0.984 at 400
  (`bench/results/2026-11-03-ccx53/2026-11-03-f75237d-two-machines-tuned/results-scale.json`). The CCX53 pair is slower per call
  than the CCX33 pairs, so its latencies don't compare with the table's other rows.
- **16-bit against 32-bit vectors at 1M** (at `ef_construction=128`), three index builds each, 200 queries per build, unfiltered
  (`results-vector-memory.json`, tuned): at `ef_search=400`, `halfvec` averages 0.984 (0.975–0.992) and `vector`
  0.985 (0.983–0.987); at 100, 0.957 against 0.968; at 40, 0.919 against 0.935. Default Postgres: 0.985 against 0.992
  at 400, 0.969 against 0.983 at 100, 0.925 against 0.952 at 40. `halfvec` is lower at narrower searches, by 1.6 to 2.7
  points at 40 and 1.1 to 1.4 at 100 (tuned, then default); at 400, the breadth ReceiptDB picks, the gap is inside one type's build-to-build spread.
  On SQuAD the two are equal at every breadth (0.992 against 0.991 at 100). At `ef_construction=256` (three 8-vCPU
  servers, three builds each, `bench/results/2026-11-04-ccx33-three-machines-ab/2026-11-04-d91ba09-three-machines.4-tuned/results-vector-memory.json`):
  at 400, `halfvec` 0.996 on every build against `vector` 1.000, a small cost outside the build spread, with an index
  40% smaller (1,219 against 2,048 MB); within a point at 100 and 40 (0.992 against 0.993, 0.956 against 0.960);
  re-ranking the 16-bit candidates against 32-bit vectors gives 1.000; SQuAD equal.
- **The share a caller may read** at 1M (`results-realism.json`): 4.1 / 4.5 / 14.1 / 28.4 / 18.5 ms p50 tuned for a
  caller who can read 50% / 10% / 1% / 0.1% / 0.01% (7.0 / 7.7 / 26.1 / 38.2 / 24.2 ms default).
- **Lineage and labels**, against plain pgvector at 1M: +1.9 ms unfiltered and +6.7 ms at 1% tuned (+1.5 / +7.9 ms
  default); 3,556 against 4,136 bytes per chunk.

## Throughput on 32 vCPUs

`main` at `a25e7f2`, 2026-12-01, three Hetzner CCX53s on one private network: tuned PostgreSQL 17.12 alone on the
first, the API on the second under `receipt serve`'s default worker pinning, and the load generator on the third (8
processes); the search switches on (their defaults); `max_connections` 500, 8 clients per API process, 100,000 chunks, a
filtered search with k = 10, two 60-second samples per cell, medians, no errors in any cell. The first run had
Enterprise installed and unlicensed (`bench/results/2026-11-30-ccx53-row48/2026-12-01-a25e7f2-three-machines-tuned/results-api.json`); the second, Community only
(`bench/results/2026-11-30-ccx53-row48/2026-12-01-a25e7f2-three-machines.2-tuned/results-api.json`).

| Processes (clients) | Searches/s (samples), p95, Enterprise installed | Searches/s (samples), p95, Community only | Database host, cores of 32 busy, by sample | API cores of 32 |
|---|---|---|---|---|
| 8 (64) | 4,139 (4,037, 4,241), 39 ms | — | 5.8 / 5.8 | 8.5 |
| 16 (128) | 8,314 (8,338, 8,291), 33 ms | — | 10.6 / 10.6 | 17.6 |
| 24 (192) | 10,931 (10,930, 10,932), 36 ms | — | 11.7 / 11.6 | 24.4 |
| 32 (256) | 13,233 (12,759, 13,706), 53 ms | **13,605** (13,621, 13,590), 36 ms | 12.4 / 13.0 (Community 12.9 / 13.0) | 30.2 (Community 31.3) |
| 40 (320) | 12,629 (12,193, 13,065), 86 ms | 12,835 (12,868, 12,803), 52 ms | 12.1 / 12.5 (Community 12.7 / 12.8) | 30.0 (Community 31.5) |

- The API machine is the limit: 31.3 of its 32 vCPUs busy at 32 processes, the database host 12.9–13.0 of 32. 40
  processes on 32 vCPUs serve 5–6% less than 32 (5% with Enterprise installed, 6% Community only), and the Community
  run's p95 grows from 36 to 52 ms. Run one process per vCPU. The load host stayed under 9.8 of its 32 vCPUs.
- Enterprise installed or not: at 32 processes the Enterprise run's first sample (12,759, p95 68 ms) is the low one;
  its second (13,706) is above both Community samples, so any difference is inside the run-to-run spread.
- **A small API machine** (2026-11-04, `main` at `3590ea3`, the search switches off;
  `bench/results/2026-11-04-ccx53-three-machines/2026-11-04-3590ea3-three-machines.2-tuned/results-api.json`): the API on 8
  of a CCX53's vCPUs (4 cores and their SMT siblings) against a 32-vCPU database host: 897 / 1,759 / **2,744**
  searches/s at 2 / 4 / 8 processes (p95 100 / 53 / 43 ms).
- Writes spread more than searches (up to ±12% between samples): the first run's medians 3,230 / 5,960 / 8,262 /
  10,088 / 11,098 requests/s at 8 to 40 processes.
- **CPU per search.** 2.3 ms of API CPU and 0.95 ms of database CPU a search at 13,605 searches/s (Community only, 32
  processes): for vector search the database host needs about 40% of the API's cores. Without worker pinning, 16 and
  24 processes served 37% less (2026-11-03/04, `main` at `f75237d`, the search switches off, two CCX53s:
  `bench/results/2026-11-03-ccx53/2026-11-04-f75237d-two-machines.2-tuned/results-api.json` against
  `bench/results/2026-11-03-ccx53/2026-11-03-f75237d-two-machines-tuned/results-api.json`).
- This pair's round trip is 0.66 ms on average (a statement 0.32 ms), slower per call than the CCX33 pairs', so its
  p95s don't compare with theirs; throughput does, at the 20% gate.

## On 8 vCPUs at `ef_construction=256`

Three CCX33s on one private network (PostgreSQL alone, the API, the load generator), tuned, Community only, `d91ba09`,
2026-11-04. This pair was noisier per call than the `bd69c8e` pair: ping 0.48–0.66 ms against 0.34, a statement round
trip of 0.17–0.21 ms against 0.16.

- **Recall at 1M** (trust and licence filters, 200 queries, three builds;
  `bench/results/2026-11-04-ccx33-three-machines-ab/2026-11-04-d91ba09-three-machines.4-tuned/results-scale.json`): at `ef_search=400`, 0.997, 0.997
  and 0.996 (±0.003) at p50 5.3–5.9 ms; at 200, 0.987–0.997; at 100, 0.972–0.995. 400 is the breadth that holds on
  every build, so ReceiptDB keeps it at 500k vectors and above. Builds 228–231 s.
- **Real embeddings** (SQuAD, `ef_search=100`, commercial + verified-only;
  `bench/results/2026-11-04-ccx33-three-machines-ab/2026-11-04-d91ba09-three-machines.4-tuned/results-real.json`): p50 3.96 ms, recall 0.980, against
  3.26 ms on the `bd69c8e` pair. On this pair the bare 16-bit index on SQuAD also answered slower (1.20–1.37 ms at 100
  against 0.75–0.82, the same index settings), so part of the difference is the pair; a same-pair cross-check is still
  to run.

## The search switches, on by default

`RECEIPTDB_SEARCH_FEWER_MESSAGES` caches a search's settings for a second and sends them with the search in one
pipeline (no BEGIN or ROLLBACK a search); `RECEIPTDB_SEARCH_GENERIC_PLAN` runs the prepared search under one generic
plan, so it isn't planned again on every execution ([ops/scaling.md](ops/scaling.md#the-search-index) has the
plan-cache memory it holds). Both are `on` unless set `off`. Measured on 2026-11-05, both against neither, A/B/A (both off, both on, both off
again) on three machines on one private network (PostgreSQL alone on one, the API on a second, the load on a third),
tuned, Community only, 100,000 chunks, a filtered search with k = 10, the same load in every arm, two 60-second samples
per cell, medians, no errors: on three CCX33s at `3fddd32` and on two CCX53s with a CCX33 for the load at `6b0c087`
(each arm's `results-api.json`, listed under the table).

| Shape | Processes | Searches/s, both off (the controls) | Both on | Gain | Database CPU a search, off → on |
|---|---|---|---|---|---|
| 8 vCPUs, three CCX33s | 1 | 431 | **537** | +25% | 5.4 → 1.7 ms |
| | 2 | 858 | **1,073** | +25% | 4.6 → 1.7 ms |
| | 4 | 1,624 / 1,636 | **1,978** | +21 to +22% | 2.7 → 1.6 ms |
| | 8 | 2,476 / 2,526 | **3,144** | +24 to +27% | 2.6–2.7 → 1.15 ms |
| 32 vCPUs, two CCX53s and a CCX33 for the load | 32 | 10,405 / 10,198 | **14,531** | +40 to +42% | 2.8–2.9 → 0.92 ms |

- At 1 and 2 processes it is one pair (no second control); each cell's two samples agree within 1%. A small install
  gains as much as a large one.
- With both on, the database stops being the limit: at 32 processes it was 13.1–13.6 of 32 cores busy (27–30 with both
  off) and the API machine 31.1–31.7 of 32, so the API is the limit; at 8 processes on 8 vCPUs the database was 3.6 of
  8 busy and the API 7.3–7.4. Planning went from 1.1–1.9 ms a call to 0.002–0.003.
- Fewer messages alone, at 32 processes: 13,514 searches/s (+30 to +33%), the database still 29–30 of 32 busy at 2.2 ms
  a search; the generic plan on top took it to 0.92 ms. Under a k mix (5, 10, 25 and 50) on 8 vCPUs, the generic plan
  alone added 10% (2,813 → 3,100).
- Writes: unchanged at 1, 2 and 32 processes; on 8 vCPUs the switched-on arm's writes were 3% under the controls' at 4
  processes and 8–10% under at 8 (not attributed).
- **Through PgBouncer in transaction mode** (PgBouncer 1.24, three 32-vCPU servers, 100,000 chunks, one schema, 60 s
  samples, 2026-11-30 and 2026-12-01; no errors, no prepared statement lost), a warm indexed search is one round trip
  with the first switch on, and the second applies only with `RECEIPTDB_POOLER_PREPARED=on` (off by default; it needs
  a pooler that tracks prepared statements, PgBouncer 1.22 or later with `max_prepared_statements` above 0). At 32 API
  processes vector search served about 10,000 searches a second with it off (9,516–10,370) and 12,400 with it on
  (11,831–12,779), 24% more, against about 13,500 on direct connections; at 16 processes the two tie at about 7,600,
  and the database's busy cores fall from 17 to 12 (from 27 to 13 at 32). Hybrid search, where the database is the
  limit, served 1,690 off and 1,760 on (4% more). One schema is the best case: a backend plans a search again when it
  runs under another tenant's schema than its last. The runs: `bench/results/2026-11-30-ccx53-pooler-ab` and
  `bench/results/2026-12-01-ccx53-ab-hybrid`, each arm's `results-api.json.gz`. Vector search, off:
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-11-30-7e0e182-three-machines-tuned/results-api.json.gz` and
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-12-01-7e0e182-three-machines.4-tuned/results-api.json.gz`, and
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines.8-tuned/results-api.json.gz`; on:
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-11-30-7e0e182-three-machines.2-tuned/results-api.json.gz`,
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-12-01-7e0e182-three-machines.3-tuned/results-api.json.gz` and
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines.7-tuned/results-api.json.gz`; direct:
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-12-01-7e0e182-three-machines-tuned/results-api.json.gz` and
  `bench/results/2026-11-30-ccx53-pooler-ab/2026-12-01-7e0e182-three-machines.2-tuned/results-api.json.gz`. Hybrid search, off:
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines-tuned/results-api.json.gz` and
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines.6-tuned/results-api.json.gz`; on:
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines.2-tuned/results-api.json.gz` and
  `bench/results/2026-12-01-ccx53-ab-hybrid/2026-12-01-6521f47-three-machines.5-tuned/results-api.json.gz`. The figures above are direct connections.
- The runs, each arm's `results-api.json`. On 8 vCPUs, both off:
  `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines-tuned/results-api.json` and
  `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.3-tuned/results-api.json` (4 and 8
  processes), `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.4-tuned/results-api.json` (1 and
  2); both on: `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.2-tuned/results-api.json` (4 and
  8), `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.5-tuned/results-api.json` (1 and 2); the
  k mix, fewer messages alone and both on:
  `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.6-tuned/results-api.json`,
  `bench/results/2026-11-05-ccx33-levers/2026-11-05-3fddd32-three-machines.7-tuned/results-api.json`. On 32 vCPUs, both
  off: `bench/results/2026-11-05-ccx53-levers/2026-11-05-6b0c087-three-machines-tuned/results-api.json` and
  `bench/results/2026-11-05-ccx53-levers/2026-11-05-6b0c087-three-machines.4-tuned/results-api.json`; fewer messages
  alone: `bench/results/2026-11-05-ccx53-levers/2026-11-05-6b0c087-three-machines.2-tuned/results-api.json`; both on:
  `bench/results/2026-11-05-ccx53-levers/2026-11-05-6b0c087-three-machines.3-tuned/results-api.json`.

## Search at 100,000 chunks

Clustered data, 200 queries, k = 10 (`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`,
`results-clustered.json`):

| Search | p50 / p95, default | p50 / p95, tuned | recall@10, default / tuned |
|---|---|---|---|
| **HNSW, `ef_search=100` (the default below 500k)** | **2.8 / 3.2 ms** | **3.1 / 4.0 ms** | 0.987 / 0.990 |
| HNSW, `ef_search=100`, commercial + verified-only | 3.0 / 3.7 ms | 3.0 / 3.9 ms | 0.987 / 0.991 |
| HNSW, `ef_search=40` | 2.7 / 3.1 ms | 2.7 / 3.3 ms | 0.948 / 0.960 |
| HNSW, `ef_search=400` | 4.2 / 5.1 ms | 5.0 / 6.5 ms | 0.991 / 0.995 |
| Exact, no index | 21.2 / 22.1 ms | 17.8 / 19.5 ms | 1.000 |
| Plain pgvector, exact, for comparison | 19.6 / 20.9 ms | 16.2 / 17.2 ms | 1.000 |

Filters cost nothing measurable with an index, and every filtered query returned the full k = 10 (pgvector's
iterative index scans, plus an exact path for callers who can read very little). The index built in 8.7 / 6.7 s.
Uniform random vectors, HNSW's worst case, collapse recall in plain pgvector and ReceiptDB alike: uniform unit vectors
in 384 dimensions are nearly equidistant, so they don't predict behaviour on real embeddings.

## Hybrid search: retrieval quality

1,000 SQuAD questions over 5,000 paragraphs: does search find the paragraph each question was written about?
(`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`, `results-hybrid.json`)

| Mode | hit@1 | hit@5 | MRR@10 | p50, default / tuned | p95, default / tuned |
|---|---|---|---|---|---|
| vector | 0.635 | 0.862 | 0.734 | 2.6 / 2.2 ms | 3.0 / 2.6 ms |
| keyword | 0.714 | 0.888 | 0.790 | 12.7 / 10.1 ms | 30.6 / 19.8 ms |
| **hybrid** | **0.727** | **0.912** | **0.809** | 15.0 / 12.1 ms | 25.5 / 21.4 ms |

Hybrid wins by about 9 points of hit@1 and 5 of hit@5 over vectors alone: keyword search catches the names, numbers
and rare words that embeddings blur, and reciprocal rank fusion keeps vector search's grip on paraphrase. SQuAD
questions share their paragraph's words more than real users' questions do, which flatters keyword search. English
stemming only.

## Ingest and retraction

Through the library, per chunk (a chunk record, an embedding record and its vector), vectors precomputed
(`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`, `results-clustered.json`):

| | Default | Tuned |
|---|---|---|
| `derive` + `put_embedding`, one at a time | 206 chunks/s (4.9 ms) | 298 chunks/s (3.4 ms) |
| **`derive_many`, 1,000 chunks per call** | **4,143 chunks/s (0.24 ms)** | **4,414 chunks/s (0.23 ms)** |
| Retracting one source with 22 descendants (10 chunks, 10 embeddings, 1 answer) | 4.7 ms | 5.5 ms |
| … with 211 descendants | 15.0 ms | 16.3 ms |
| … with 2,101 descendants (1,000 chunks, 1,000 embeddings, 100 answers) | 134 ms | 109 ms |

Batch ingest is about 15 to 20 times faster than one at a time, and the framework adapters use it. Computing
embeddings, not the ledger, is usually the dominant cost.

## API throughput

The HTTP API with 1 to 8 server processes (`receipt serve --workers N`), 64 concurrent keep-alive connections, 100,000
chunks with an HNSW index; a search is a filtered vector search with k = 10, a write is one chunk and its embedding
(`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`, `results-api.json`):

| Server processes | Searches/s, default / tuned | Search p50 / p95 / p99, tuned | Writes/s, default / tuned | API CPU, tuned |
|---|---|---|---|---|
| 1 | 493 / 415 | 147 / 207 / 219 ms | 272 / 235 | 1.3 cores |
| 2 | 859 / 731 | 99 / 150 / 194 ms | 472 / 418 | 2.4 cores |
| 4 | 1,375 / 1,233 | 42 / 97 / 138 ms | 749 / 674 | 4.5 cores |
| **8** | **2,302 / 2,051** | **28 / 52 / 98 ms** | **1,240 / 1,130** | 6.8 cores |

No errors at any count. Throughput grows with every process added: run one process per vCPU of the API machine (hardware
thread), and size PostgreSQL's `max_connections` for processes × pool size × replicas ([ops/scaling.md](ops/scaling.md)).
The API spends about 2.6 to 3.6 ms of CPU per search on these 8-vCPU machines, with the search switches off. On 32
vCPUs with them on, 2.3 ms of API CPU and 0.95 ms of database CPU a search ("Throughput on 32 vCPUs", above): for
vector search the database host needs about 40% of the API's cores.

## A caller who can read little

Every record readable by one of 100 groups; the restricted caller holds one group (1% of the corpus), the unrestricted
caller all of them. Search p50, k = 10, default Postgres (`bench/results/2026-10-31-bd69c8e-two-machines-default`,
`results-restricted.json`):

| Chunks | Unrestricted, no index (exact) | Restricted, no index | Unrestricted, HNSW | Restricted, HNSW present |
|---|---|---|---|---|
| 25,000 | 12.8 ms | 3.7 ms | 3.3 ms | 3.8 ms |
| 100,000 | 22.4 ms | 12.3 ms | 3.1 ms | 12.4 ms |
| 200,000 | 34.5 ms | 25.5 ms | 3.6 ms | 25.3 ms |

A caller who can read little is searched filter-first, through an index on who can read what, whether or not the
HNSW index exists: an index scan would come back short. Every search returned k results.

## One million chunks: access, data shapes and the provenance tax

1,000,000 clustered chunks, k = 10, 100 queries (`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`,
`results-realism.json`).

**How much a caller can read.** One corpus in which a caller holding one group reads a given share of it; search with
the HNSW index present:

| Caller reads | Path | p50 / p95, default | p50, tuned | recall@10, default |
|---|---|---|---|---|
| everything | HNSW | 6.6 / 8.2 ms | 4.0 ms | 0.989 |
| 50% | HNSW, iterative scan | 7.0 / 11.1 ms | 4.1 ms | 0.991 |
| 10% | HNSW, iterative scan | 7.7 / 8.8 ms | 4.5 ms | 0.995 |
| 1% | HNSW, iterative scan | 26.1 / 48.3 ms | 14.1 ms | 0.973 |
| 0.1% | filter-first, exact | 38.2 / 40.4 ms | 28.4 ms | 0.999 |
| 0.01% | filter-first, exact | 24.2 / 26.4 ms | 18.5 ms | 1.000 |

Without an index, a caller who reads everything took 154 ms on default Postgres (exact, recall 1.0). A `meta` filter
selecting the same share instead of an access label took 518 ms at 1% on default Postgres in this run; the access
label is the indexed path.

**Data shapes**, search p50 with the HNSW index present, default Postgres:

| Shape | p50 |
|---|---|
| A caller in 1 / 100 / 1,000 groups, reading 1% | 27 / 30 / 59 ms |
| Zipf-skewed groups: the largest (175,300 chunks), a median (200), a small one (60) | 7.4 / 25.8 / 23.3 ms |
| A 1,000-chunk tenant beside 19 others and the 1M one / the 1M tenant | 7.9 / 7.1 ms |
| Listing 50 records: the first page / after 1,000,000 / a 41-record document | 1.1 / 1.0 / 0.9 ms |
| Lineage 50 derivations deep: derive at depth / explain / retract the root (51 records) | 1.5 / 3.4 / 7.2 ms |
| Labels of 106 readers, 10 egress destinations and 20 subjects, against 6 readers (reads 10%) | 6.2 against 4.9 ms |

Large label sets cost bytes more than time: 3,767 bytes of `records` per chunk against 1,240.

**One source with 2,000,000 descendants** (1,000,000 chunks and their embeddings), each operation in one
transaction:

| Operation | Default | Tuned |
|---|---|---|
| Impact preview | 11.0 s | 10.1 s |
| Relabel | 224 s | 219 s |
| Retract | 108 s | 100 s |
| Listing the document's newest 50 records | 0.95 ms | 0.87 ms |

**One source with 10,000,000 descendants** (5,000,000 chunks and their embeddings), through the library, which
sets no cascade ceiling of its own, default Postgres (`bench/results/2026-10-31-bd69c8e-two-machines-default`,
`results-cascade.json`):

| Operation | Time |
|---|---|
| Impact preview | 56.9 s |
| Relabel | 1,330.8 s |
| Retract | 564.5 s |
| Listing the document's newest 50 records | 0.87 ms |

The server's cascade ceiling (`RECEIPTDB_CASCADE_TIMEOUT`, 600 s by default) holds a retract of 10 million
descendants; a relabel, the slowest, reaches it at about 4.5 million at the rate measured here (two million took
224 s, ten million 1,331 s). Raise the ceiling or narrow the operation beyond that.

**The provenance tax.** The same vectors in a plain pgvector table (id, payload, readers as `text[]`, embedding)
with the same HNSW parameters:

| | Plain pgvector | ReceiptDB |
|---|---|---|
| Storage per chunk (table and indexes) | 4,136 bytes (32-bit vectors) | **3,556 bytes** (records 1,131, edges 249, vectors 2,175) |
| Search, no filter / reads everything, p50 default / tuned | 3.9 / 3.0 ms | 5.5 / 4.9 ms |
| recall@10, no filter / reads everything, default / tuned | 0.986 / 0.986 | 0.989 / 0.978 |
| Search, readers filter 1% / reads 1%, p50 default / tuned | 12.6 / 8.7 ms | 20.5 / 15.4 ms |
| recall@10, 1%, default / tuned | 0.973 / 0.975 | 0.973 / 0.971 |
| Batch writes, per chunk, default / tuned | 0.10 / 0.11 ms, 1,740 bytes of WAL | 0.16 / 0.19 ms, 5,516 bytes of WAL |
| HNSW build, 1M, tuned, graph in memory | 2.9 min | 2.6 min |

ReceiptDB stores a chunk in 14% less than plain pgvector with 32-bit vectors, writes it in about 1.6 to 1.7 times
the time and 3.2 times the WAL of a bare `INSERT`, and searches about 2 ms slower unfiltered and 7 to 8 ms slower for
a caller who reads 1% (6.7 tuned, 7.9 default). `bench/wal.py` breaks the WAL down by table and index. Both builds
had `maintenance_work_mem` above their graph's size (the plain build's three in-memory builds took 172.1 to 173.1 s,
`bench/results/2026-10-31-bd69c8e-two-machines-tuned`, `results-vector-memory.json`); a build that runs out of it
finishes on disk and takes longer, whichever table it indexes ([ops/scaling.md](ops/scaling.md#the-search-index)).
On default Postgres, where ReceiptDB's build gives itself that memory, it took 6.1 min (365.1 s,
`bench/results/2026-10-31-bd69c8e-two-machines-default`, `results-realism.json`).

**Vector memory.** The HNSW index for 1M 384-dimension vectors, by how the vectors are stored
(`bench/results/2026-10-01-94cc215-two-machines-{default,tuned}`, `results-vector-memory.json`; the recall
comparison at the current commit is in the headline figures above):

| Stored as | Index | Build, default / tuned |
|---|---|---|
| `vector` (32-bit) | 2,048 MB | 25.8 / 3.9 min |
| `halfvec` (16-bit, what ReceiptDB stores) | 1,214 MB | 20.5 / 2.5 min |
| binary, re-ranked | 456 MB | 13.6 / 1.9 min |

`halfvec` takes 41% off the index. Binary quantization loses too much recall to offer (0.72 at best re-ranked ×40 on
the synthetic corpus, 0.97 on SQuAD). `halfvec` costs 0.4 points of recall at the current settings (0.996 against
1.000 at `ef_search=400`, "The headline figures, re-measured", above). The levers for more recall are the graph and the
search breadth: at 1M, `ef_construction=256` (the default at 500k vectors and above) found 0.996–0.997 against 0.981–0.984 at 128 on the same
pair of servers, for a build about 45% longer ([ops/scaling.md](ops/scaling.md#the-search-index)), and `receipt index
build --ef-search N` stores a breadth for the model.

## Record IDs

A record's ID is the SHA-256 of what it is (its kind, payload, inputs, transform and model), so the same content
written twice lands once with no lookup, and anyone can recompute the ID a certificate names. The price is that a hash
is random, so each insert lands at a random point of every index keyed by it. A million inserts in batches of 1,000
into a table with a primary key alone (two machines, default Postgres;
`bench/results/2026-10-02-359ca19-two-machines-default/ids.log`):

| Key | Insert | WAL | Primary-key index |
|---|---|---|---|
| bigint, ordered | 4.0 s | 125 MB | 45 MB |
| 64-character hex, ordered | 5.4 s | 258 MB | 193 MB |
| 64-character hex, content hash (ReceiptDB) | 9.3 s | 397 MB | 249 MB |

Set against the whole ingest path (a million chunks in about 207 s on the same servers), the key's share is about 2%
and 56 MB of index per million chunks for each index keyed by ID. Not yet measured: the regime where the ID-keyed
indexes outgrow memory (10 million chunks and more).

## Soak

Mixed load through the HTTP API for 60 minutes over the network: 8 workers ingesting documents with access rules and
data subjects, searching (vector and hybrid, as different callers), recording answers, retracting, relabelling and
erasing; default Postgres and, on purpose, no HNSW index (`bench/results/2026-09-30-9d68a8c-two-machines-default`,
`results-soak.json`):

| Operations | Errors | Server memory | Database connections | p95 latency, start → end | Live rows at the end |
|---|---|---|---|---|---|
| 274,011 | 0 | 80–82 MB | 10–17 | 51 → 892 ms | 1.63M |

Memory and connections stay flat; latency rises with the data because, without an index, vector search is exact.

The soak's settings are a profile (`python -m bench.soak --profile`). `gh13`, the default and `bench/run-all.sh`'s
`soak` step, is the run above: `RECEIPTDB_AUTO_INDEX=off`, a 20-word vocabulary that puts every query word in about 46%
of chunks, a retract on 15% of the load's iterations, and a corpus that grows all run. `steady` (the `soak-steady`
step, on the tuned pass, only when `STEPS` names it) measures a bounded corpus at its steady state: 1M chunks preloaded
and indexed before the load, then `RECEIPTDB_AUTO_INDEX=on`, 5,000 words drawn with Zipf weights from a fixed seed,
with queries leaving out the dozen words in more than 10% of chunks, as stop words (a query word is in 1.7% of chunks
on average, 0.5% at the median and 5.6% at the 90th percentile), retracts on 5% of iterations (about 3% of HTTP
calls), and ingest held so the active chunks stay at the preloaded count (retract / 0.8 at the base, since erasure
in time takes every document about a data subject, a fifth of them, moved each minute by the shortfall):

    SOAK_MINUTES=1440 STEPS=soak-steady bench/run-all.sh tuned

`results-soak.json` is written after every sample and records the settings, `shared_buffers`, the index's build and
state, the active chunks and every row (retraction keeps a record and its vector, so the tables grow under a flat
active corpus: that is the ledger's design, not a leak), autovacuum, checkpoints and wait events, free disk and, for each minute, p50 and p95 by operation (`by_op`: search, vector and hybrid
apart, each kind of write, retract, relabel, erase, followups), of the calls that did their work, with 4xx, timeouts
and errors counted beside them. A run is stopped, with what it measured kept, when the server exits, errors pass 1%
of calls for three samples in a row, the index isn't ready 30 minutes after the corpus needs one, or the database's
machine has under 10 GB free (or its free disk can't be read three samples in a row).

## Erasure under live load

One person spread over 101,000 records (1,000 documents, each with 50 chunks and their embeddings) in a ledger of
505,000, erased with `erase(subject=...)` while four writers ingested new documents, four searchers queried, and a
webhook deliverer sent the erase event to a receiver (`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`,
`results-erasure.json`, `python -m bench.erasure`):

| | Default | Tuned |
|---|---|---|
| The erasure, in one transaction | 11.3 s | 14.2 s |
| Records about the person left / vectors of erased records left | 0 / 0 | 0 / 0 |
| The webhook, after the commit | 0.14 s | 0.06 s |
| Writes per second before / during / after | 283 / 193 / 276 | 177 / 108 / 133 |
| Search p95 before / during / after | 86 / 146 / 105 ms | 77 / 103 / 81 ms |
| Errors | 0 | 0 |

The target is the erasure and its webhook within ten minutes, to leave a deployment days of GDPR's month for
everything around it. CI checks the same at 10,100 records (`tests/test_erasure_at_scale.py`).

## The audit chain

Enterprise's tamper-evident event chain, on and off (`bench/chain.py`). Two schemas loaded alike; writers are
processes on their own connections, writing one chunk and its embedding at a time (two events) or batches of 50
(`derive_many`, one event); the schemas alternate over three 20-second rounds per row. The ratio is chained against
unchained throughput, the median of the rounds' ratios; the target is at least 0.8 at 16 writers
(`bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`, `results-chain.json.gz`):

| Writers | One at a time, default / tuned | Batches of 50, default / tuned | Longest wait from commit to chained, one at a time / batches, tuned |
|---|---|---|---|
| 1 | 0.99 / 0.98 | 1.00 / 1.00 | 1.2 / 1.0 s |
| 4 | 0.97 / 0.98 | 1.03 / 0.99 | 2.5 / 1.2 s |
| 16 | **0.91 / 0.87** (2,507 chunks a second against 2,881, tuned) | **1.04 / 0.93** (17,428 against 18,595, tuned) | 5.6 / 1.5 s |
| 32 | 0.87 / 0.91 | 0.99 / 0.93 | 8.7 / 1.7 s |

One chainer appends about 7,500 to 7,800 events a second on these machines. Writers one chunk at a time make two
events per chunk, so 16 or more of them keep it near its limit: that is what they lose, and why the wait to be chained
grows with them. What the chain costs is that wait before an event is tamper-evident; `receiptdb_chain_lag_seconds`
follows it ([enterprise/audit-log.md](enterprise/audit-log.md)).

## The live recheck at the source

What Enterprise's live recheck at the source adds to a search (`bench/recheck.py` measures it against a mocked
SharePoint source with a fixed latency per request). The recheck sends each document's two requests (the item and its
permissions) at once, so one cold search pays about one request's round trip; searches at once over the same
documents share their reads, and a warm search (the default 10 s cache) reads nothing from the source. Against live
SharePoint the recheck passed every check of the [live validation](validation/README.md). A process sustains about
`RECEIPTDB_RECHECK_CONCURRENCY` ÷ (k × one request's round trip) searches a second over distinct documents: 32 at
k = 10 and 100 ms. Past that, a read that would miss the deadline isn't sent and the search answers 503 with
`Retry-After` rather than returning fewer results. Size `RECEIPTDB_RECHECK_CONCURRENCY` within the source's quota
([enterprise/live-recheck.md](enterprise/live-recheck.md), "What it costs").

## The authorization engine's document side

What Enterprise's readers from an authorization engine cost (`bench/authz.py`, against SpiceDB and OpenFGA): a sync
and the watcher's reconcile each make requests in proportion to the documents, so size a daily reconcile against the
engine's quota, and a revocation reaches ReceiptDB within the watcher's polling interval (`--poll`, 60 s
by default). Hosted engines (AuthZed, Auth0 FGA) aren't measured.

## Upgrading

How an upgrade behaves at scale (`bench/upgrade.py`): the earlier release's own code creates the schema and loads the
corpus, then this code brings it up to date, each migration in its own transaction, while a read of `records` and an
insert into `events` are each tried every 20 ms on connections of their own. Each step waits at most 2 s for a lock before giving way to traffic and trying again; `docs/ops/upgrading.md` lists
what each migration locks. On two machines, numbering a million events for the change feed took 8.9 s
(`bench/results/2026-10-02-359ca19-two-machines-default/`), and retention by archive-and-delete removed the oldest
million of 5 million events in 12.8 s, the slowest batch 0.7 s (the same run, `results-events-retention.json`).

## A million events and a million answers

The work that grows with a ledger's history, not its traffic: a webhook endpoint replaying the whole change feed, an
audit export of every receipt, and a retraction that reaches thousands of answers. The 1.0 release candidate's code
(`7508cb6`), 2026-12-01, tuned PostgreSQL 17.11 alone on one Hetzner CCX53 (32 vCPUs) and the benchmark on a second, on
one private network (`bench/results/2026-12-01-ccx53-rc1-figures/2026-12-01-7508cb6-three-machines-tuned/results-webhook-catchup.json`,
`bench/results/2026-12-01-ccx53-rc1-figures/2026-12-01-7508cb6-three-machines-tuned/results-answers-scale.json`,
`bench/results/2026-12-01-ccx53-rc1-figures/2026-12-01-7508cb6-three-machines-tuned/results-answers-scale-unprepared.json`;
the machines and settings in `bench/results/2026-12-01-ccx53-rc1-figures/2026-12-01-7508cb6-three-machines-tuned/environment.txt`):

| | Time | Rate |
|---|---|---|
| A new webhook endpoint replays a feed of 1,000,000 events from its start (`RECEIPTDB_WEBHOOK_FROM=start`), 100,000 of them lifecycle events, to a receiver that answers at once | **77.5 s** | **12,910 feed events a second**; every lifecycle event delivered once and in order, in 10,000 POSTs |
| Every receipt of 1,000,000 answers exported (what `receipt audit` writes: a line an answer, its lineage down to the sources) | **92.3 s** | **10,837 receipts a second**, 1.4 GB |
| The same export without prepared statements, as behind a transaction-mode pooler | 94.2 s | 10,618 receipts a second |
| Ten sources retracted, which flags 19,816 of those answers | 2.8 s | 0.21 to 0.39 s a source, about 2,000 answers each |
| 5,000 of the follow-ups those retractions opened, listed | 0.27 s | |

An endpoint added to a ledger with a million events of history is current in under a minute and a half, and a receiver
back from an outage drains its backlog at the same rate; a slower receiver adds its own answer time to each POST. A
million answers' receipts export for an auditor in about a minute and a half, and going without prepared statements,
as the API does behind a transaction-mode pooler, costs 2% (one run each; the receipts are built and serialised as
`receipt audit` writes them, and counted rather than written to disk). The corpus: 1,000,000 answers, each built on two of 10,000 passages from 1,000 sources.

## Caveats and what's not measured

- PostgreSQL runs in Docker on the same kind of server in every run; managed PostgreSQL isn't measured for
  performance (RDS, Cloud SQL and Azure Flexible Server were validated for correctness:
  [live validation](validation/README.md)).
- The largest corpus is 1M chunks on one PostgreSQL server; a 10-million-chunk corpus under search, many tenants and
  read replicas aren't measured yet, nor the cost of random record IDs on indexes that outgrow memory.
- Each run's logs and profiles are kept by the maintainers; the result files are in `bench/results/`.
