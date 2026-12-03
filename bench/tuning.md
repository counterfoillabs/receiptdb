# Tuned benchmark configuration

The benchmarks run twice: once on Postgres's defaults (`docker-compose.yml`, with
`pg_stat_statements` loaded by `docker-compose.statements.yml`, unless `STATEMENTS=0`, the control: its
cost was inside the run-to-run noise), and once tuned for the machine (`docker-compose.bench.yml`), on a dedicated 8-vCPU, 32 GB server. The tuned settings are a
reasonable starting point for a production instance of that size, not a ceiling.

## Postgres

| Setting | Default | Tuned | Why |
|---|---|---|---|
| `shared_buffers` | 128MB | 8GB | About 25% of RAM; the 1M-chunk corpus (4.3 GB) stays cached |
| `huge_pages` | try | try, with huge pages reserved by the OS | Fewer TLB misses with large shared buffers |
| `effective_cache_size` | 4GB | 24GB | Tells the planner how much the OS caches |
| `work_mem` | 4MB | 32MB | Sorts and hash joins in exact search and cascades |
| `maintenance_work_mem` | 64MB | 2GB | HNSW builds need the graph in memory |
| `max_parallel_maintenance_workers` | 2 | 4 | Parallel index builds |
| `max_parallel_workers_per_gather` | 2 | 4 | Parallel scans |
| `random_page_cost` | 4 | 1.1 | NVMe: random reads cost about as much as sequential ones |
| `effective_io_concurrency` | 1 | 200 | NVMe queue depth |
| `wal_buffers` | 4MB | 64MB | Batch writes |
| `max_wal_size` | 1GB | 8GB | Fewer forced checkpoints during bulk loads |
| `checkpoint_timeout` | 5min | 15min | Same |
| `wal_compression` | off | lz4 | Less WAL during index builds |
| `jit` | on | off | Short queries don't repay compilation |

**Unchanged on purpose:** `fsync`, `synchronous_commit` and `full_page_writes` stay on, and autovacuum
stays on. Turning them off makes write benchmarks faster by giving up the durability ReceiptDB promises
(a retraction or erasure that returned is on disk).

## Operating system and Docker

- **Huge pages:** `sysctl vm.nr_hugepages=4400` (8 GB of shared buffers in 2 MB pages, plus headroom).
- **Dirty-page limits:** `vm.dirty_background_bytes=268435456` and `vm.dirty_bytes=1073741824`, for
  steadier write latency than percentages of 32 GB allow.
- **Networking:** the Postgres container uses host networking, so queries don't pass through
  `docker-proxy`. It listens on localhost only, unless `RECEIPTDB_LISTEN` adds the private address (two machines).
- **Swap:** none. Transparent huge pages: `madvise`. Disk scheduler: `none` (NVMe).

## Two machines

The production shape: Postgres on one machine, the API and the load on another, over a private
network. Run `bench/run-all.sh` on the client machine with `DB_SSH=root@<db private IP>` and
`DB_IP=<db private IP>`. Postgres is then published on the private address only
(`docker-compose.remote.yml` for the defaults; `RECEIPTDB_LISTEN` for the tuned pass), every benchmark
connects through `RECEIPTDB_DSN`, and `environment.txt` records both machines, ping's round trip and a statement's (`SELECT 1` through psycopg, p50
and p95).
The database machine runs Postgres alone during the steps: each pass starts `docker-compose.yml`'s `postgres` service
only (the file's other services are the test suite's, and no step uses them; until 2026-11-04 they all started, about
20 containers costing 0.67 busy cores idle on a 32-vCPU host, inside every database-CPU figure), the run refuses if any
other container is running there, and `environment.txt` records, before the first step, the machine's containers and idle CPU as the run found them,
followed by the `pg_stat_statements` reset.
`bench/deploy.sh` prepares the two machines; after each run, `bench/fetch.sh <client public IP>` copies the
run back.

**A third machine for the API's load.** With the load generator on the API machine, the API can't have all its
cores (on the CCX53 pair at 32 processes, the load took 3.7 of the 32). `bench/deploy.sh <db> <app> <db private>
<load> <load private>` adds a load machine (role `load`: its system `python3`, no virtualenv), and
`LOAD_SSH=root@<load private IP> LOAD_IP=<load private IP>` beside `DB_SSH` and `DB_IP` runs the `api` and `profile-api`
steps' load there: the server listens on the app machine's address on the private network (the route to `LOAD_IP`), and
`bench/load_client.py` runs the load processes over ssh (`bench.api_load --load-ssh --server-host`). The run is
`<date>-<commit>-three-machines`; each row of `results-api.json` adds `load_host` and `load_host_cpu` (the load
machine's cores busy over the load's window, so a run shows whether the load generator was the limit), and
`server_cpu_cores` is the app machine's server processes as before. `environment.txt` records the load machine, its
round trip and its per-call costs. Every other step runs as on two machines.
Sizing: the CCX53 run's load generator used 3.66 cores at 9,439 searches/s, 0.39 ms of CPU a search, so 12,000 a second
needs about 4.7 cores; a CCX33 (8 vCPU) has room for it at `--load-processes 8`, about 60% busy (each of the 4 load
processes was at 0.92 of a core at 32 server processes, near one Python process's ceiling, so give the load 8).

**`max_connections` 500 from 2026-11-05** (was 400 in the 2026-11-03 CCX53 run): bench.api_load skips a count whose
processes times the pool (10) and 10 spare exceed it, so 400 skipped 40 workers. Benchmark only; no cell at 32 workers or
fewer changes (32 x 10 + 10 fitted under 400).

**A small API machine's figure.** `API_VCPUS=8` with `LOAD_SSH` runs the `api` and `profile-api` steps under `taskset`
on 8 of the app machine's vCPUs, whole cores with their SMT siblings first (the API on 8 of a CCX53's vCPUs, 4 cores and
their SMT siblings, against a 32-vCPU database host; not a CCX33), so the
server's own pinning (`--pin auto`) pins inside them; `results-api.json`'s `server_vcpus` records how many it had.
Give it counts it can use (`API_ARGS="--workers 2 4 8 ..."`). The database is still the database machine.

**What every api step now records.** Each search row has `searches_per_s_per_api_vcpu` (searches/s over the server
processes' busy cores, `server_cpu_cores`) and `searches_per_s_per_db_vcpu` (over the database machine's mean busy
cores, `database.cpu_busy_cores_mean`), with their medians; `statements` is `pg_stat_statements` between the start of
the first sample and the end of the last (snapshots, so `bench.realism`'s earlier resets don't matter, and the setup's
load and index build aren't in it). After the measured samples, one more search sample at the largest count runs under
py-spy (`--profile-top`, 30 s): `profiled_sample` in the results, never in `runs` or `medians`, and its flame graph,
speedscope file and top functions in the pass's `profiles/api-step/`. py-spy is uv.lock's (the `bench` extra,
`bench/setup-server.sh app` checks the version) and attaches by ptrace, as root on the host (run-all.sh's preflight
checks it can; there is no container, so no `SYS_PTRACE` to grant).
**Planning time from 2026-11-05.** The tuned pass sets `pg_stat_statements.track_planning=on`
(`docker-compose.bench.yml`), so `statements` rows gain `plan_total_ms` and `plan_mean_ms` and index-usage.txt's list a
`plan_ms` column: on 2026-11-04 a search's statement execution was 1.19 ms of the 3.03 ms of database CPU it cost, and
planning is the first place the rest is looked for. PostgreSQL's documentation warns that counting it can cost
throughput itself when many connections run statements of the same shape, so both arms of an A/B carry it and a
figure for the public text is checked against a pass without it.

**An A/B arm's server settings: `API_ENV`.** `API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=1"` (space-separated
`RECEIPTDB_NAME=VALUE` words, refused otherwise) gives the `api` and `profile-api` steps' server those settings and no
other step; `environment.txt` records them (`api steps' server settings (API_ENV): ...`, `none` for the control). The
2026-11-05 A/B, each arm its own run on the same servers (the second is `<...>.2`; fetch the first before starting it, or
add `AGAIN=1`), as it ran when both search switches were off by default:

    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="--workers 32 40 --seconds 60 --repeat 2 --clients-per-process 8 --load-processes 8" STEPS=api bench/run-all.sh tuned
    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="--workers 32 40 --seconds 60 --repeat 2 --clients-per-process 8 --load-processes 8" STEPS=api API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=1" bench/run-all.sh tuned

**The generic-plan A/B (`RECEIPTDB_SEARCH_GENERIC_PLAN`, 2026-11-05): a 2×2.** With fewer messages on, the search is
prepared but planned again on every execution (8 vCPUs, 2026-11-04: `plan_mean_ms` 0.81 against `mean_ms` 0.83, about
40% of a search's 1.9 ms of database CPU). The switch runs it under one generic plan, and acts only where the search is
prepared: in the autocommit pipeline that `RECEIPTDB_SEARCH_FEWER_MESSAGES=1` (or `RECEIPTDB_ANN_PIPELINE=1`) takes. Set
alone it does nothing (the server warns), so that cell would repeat the control: the fourth arm is the generic plan on the
plain pipeline instead, without the settings cache. Four runs on the same servers, the arms' order rotated if repeated,
each fetched before the next starts (or `AGAIN=1`); as it ran before the flip (#240), when both switches were off by
default (on the flipped tree, give the control `RECEIPTDB_SEARCH_FEWER_MESSAGES=0 RECEIPTDB_SEARCH_GENERIC_PLAN=0`, the
second `RECEIPTDB_SEARCH_GENERIC_PLAN=0`, the third no setting, the fourth `RECEIPTDB_SEARCH_FEWER_MESSAGES=0
RECEIPTDB_ANN_PIPELINE=1`); `--explain-search` saves one search's plan as it ran, after the
samples (`search_plan` in `results-api.json`: `EXPLAIN (ANALYZE, BUFFERS)`'s detail through `auto_explain`, and the
prepared statement's generic and custom plan counts; `bench/explain_search.py`):

    A="--workers 32 40 --seconds 60 --repeat 2 --clients-per-process 8 --load-processes 8 --explain-search"
    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="$A" STEPS=api bench/run-all.sh tuned
    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="$A" STEPS=api API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=1" bench/run-all.sh tuned
    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="$A" STEPS=api API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=1 RECEIPTDB_SEARCH_GENERIC_PLAN=1" bench/run-all.sh tuned
    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="$A" STEPS=api API_ENV="RECEIPTDB_ANN_PIPELINE=1 RECEIPTDB_SEARCH_GENERIC_PLAN=1" bench/run-all.sh tuned

Read: the third against the second is the lever (the same messages, planning gone: the search statement's `plan_mean_ms`
should fall to about zero in `statements`, and the database host's CPU per search by about the planning's share); the
fourth against the first is the generic plan without the settings cache, and `RECEIPTDB_ANN_PIPELINE=1` alone is its
pipeline's own control if wanted. `search_plan.plan` should show the HNSW index (`Index Scan using ann_...`, `Order By`
against `$n` in a generic plan, the query's vector in a custom one) and `LIMIT 10` in the third and fourth runs.

**Both switches are on by default since 2026-11-05** (`bench/results/2026-11-05-ccx53-levers` and
`2026-11-05-ccx33-levers`; the flip PR). From that commit a run with no `API_ENV` (`none` in `environment.txt`) runs the
search with both on, and an A/B's control arm turns them off instead:
`API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=0 RECEIPTDB_SEARCH_GENERIC_PLAN=0"`. An `environment.txt` that says `none`
means the commit's defaults: both off before the flip, both on from it.

**Several k: `--k-mix`.** The switch writes k into the search's text, rounded up to 5, 10, 20, 50, 100, 200, 400 or 800
(the rows cut to k), so a connection holds at most eight prepared searches per filter shape; psycopg keeps 100 and
evicts the least recently used, which would re-prepare a search every time if there were more. `--k-mix 5,10,25,50`
gives the search bodies those ks in turn (`k_mix` in the results; the default is `10` alone). Run the third arm again
with it, `A="$A --k-mix 5,10,25,50"`, against the second with the same mix: the search's rows in `statements` should
still show `plan_mean_ms` near zero (four texts, one per bucket, each planned once per connection), and
`search_plan.prepared` a generic plan count per bucket and no custom ones.

**Behind a transaction pooler: `API_POOLER=transaction`.** The api cell through PgBouncer in transaction mode, as a
deployment behind one runs (`RECEIPTDB_POOLER=transaction`: every request one transaction, except a search, which by
default opens none and sends each statement with the request's settings in one pipeline, so an indexed search is one
round trip: `RECEIPTDB_SEARCH_IMPLICIT`, on by default. `API_ENV="RECEIPTDB_SEARCH_IMPLICIT=0"` is the arm to compare
with: the search in the request's transaction, where with `RECEIPTDB_SEARCH_FEWER_MESSAGES` on it takes its savepoint
path, five statements in two round trips).
`API_POOLER=transaction` starts `docker-compose.yml`'s `pgbouncer` service on the database machine with
`docker-compose.pooler.yml` (host networking, reaching Postgres on `DB_IP` and listening there on 54330, or on localhost
on one machine; `API_POOLER_POOL` server connections, by default four times the database machine's vCPUs; `max_client_conn`
1000), after the pass's record of that machine and just before the `api` step, and removes it after `profile-api`; the
two api steps get `bench.api_load --pooler-dsn`, and no other step sees it. The server's own direct connections
(`RECEIPTDB_DIRECT_DSN`), the step's setup, its database sampler and `statements` stay direct. `bench.api_load` refuses
unless PgBouncer's console says the database is pooled in transaction mode; `results-api.json`'s `pooler` records its
version, pool size and `max_client_conn` (`"none"` without the option), each row's `pooler_stats` is `SHOW STATS`'s
transactions, queries, server assignments and wait and transaction times over the sample (the requests went through it);
`clients_waiting_mean` (the wait time's delta over the sample's seconds) is how many clients were queued for a server
connection on average, and `servers_busy_mean` (the transaction time's less the wait's: PgBouncer 1.24 counts a client's
wait inside its transaction time) how many server connections were in a transaction, so a cell with clients waiting and
servers busy near `API_POOLER_POOL` was capped by the pool, not the database; and `statements` shows which path the
searches took: by default the settings statement (`SELECT set_config(...)`) once per search statement and no `BEGIN`
or `COMMIT` for a search; with `RECEIPTDB_SEARCH_IMPLICIT=0` the savepoint path (`SAVEPOINT $1` and `RELEASE $1`, one
per search, `BEGIN` and `COMMIT` one per request). A count is skipped past
`max_client_conn` instead of `max_connections`, since PgBouncer's pool bounds the database's side, or when its server
pool and the spare exceed `max_connections`; the preflight refuses an `API_POOLER_POOL` (the default included) that with
10 spare exceeds a pass's `max_connections` (100 in the default pass, 500 tuned) rather than run a pass whose every
count would be skipped (the default fits the default pass up to 22 database vCPUs; above that set `API_POOLER_POOL` or
`PASSES=tuned`, since one `API_POOLER_POOL` applies to both passes). Read its figures knowing that PgBouncer runs on the database machine (its CPU is inside the
database host's figures) as one process, one core: a cell at its ceiling measures the pooler. `pgbouncer-cpu.txt` in the
pass's directory has its container's cumulative CPU at `up` and `down` with their times (`usage_usec`, or utime + stime
in clock ticks): the difference over the interval is its mean busy cores, to subtract from `cpu_busy_cores_mean` for the
database's own (a mean over both api steps, their setup and idle moments included, so it understates its share under a
sample's load). `pgbouncer.log` is PgBouncer's log, kept at `down` before the container is removed; `pgbouncer-up.log`
is compose's output at `up`, plus PgBouncer's log when the start failed at Docker's level, and then both api steps
refuse at once (`--pooler-wait 0`). A PgBouncer that starts and then exits (port 54330 taken, Postgres unreachable, a
bad setting) passes `up`: the api step then refuses after its 30 s wait, and `pgbouncer.log` says why.
`RECEIPTDB_SEARCH_GENERIC_PLAN` does nothing behind it (nothing is prepared; the server warns). The cell the 2026-11-05
CCX33 session's plan named and couldn't run, both levers on:

    DB_SSH=... DB_IP=... LOAD_SSH=... LOAD_IP=... API_ARGS="--workers 8 --seconds 60 --repeat 2 --clients-per-process 8 --load-processes 8" STEPS=api API_POOLER=transaction API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=1 RECEIPTDB_SEARCH_GENERIC_PLAN=1" bench/run-all.sh tuned

Against the same `API_ARGS` and `API_ENV` without `API_POOLER` (the direct arm), on the same servers.

`bench/api_load.py` measures API throughput with 1, 2, 4 and 8 server processes.
