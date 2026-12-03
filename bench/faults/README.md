# The fault harness

What the product promises under faults, checked on recorded histories: concurrent clients drive the HTTP API while
connections are cut, every operation's invocation and completion is recorded, and a checker reads that history and
the database's final state and says, per invariant, which operations break it. The method is Jepsen's; the checker is
ours, because the product's operations are single atomic steps, not multi-key transactions (so not Elle, and not a
linearizability checker: search is top-k, so a missing record proves nothing).

Piece 1 is the core: the history, the cutting proxy and the nemesis over it, the `erasure` workload, the checker for
E0 to E6, the plants and their guard, the deterministic and randomized runners, and the report. Piece 7 adds the
other lifecycle operations' wire-triggered cases (retract, supersede, quarantine, release and relabel, each cut
mid-transaction and after `COMMIT`, checked R2 to R5 by `lifecycle.py`, with two plants), CI's step and the scheduled
run (`nightly.py`). Withdrawal and holds under concurrency, writes under retry, the feed, the other local faults, the
shrinker, failover and the server backend are later pieces; where each plugs in is under "Seams".

## Running it

```sh
python -m bench.faults.stack up --prefix m546           # Postgres 16 + pgvector 0.8.2, PgBouncer in both modes
python -m bench.faults.commit_cut --bouncer 127.0.0.1:56202 --pooler transaction
python -m bench.faults.commit_cut --bouncer 127.0.0.1:56203 --pooler session
python -m bench.faults.erasure_cut --bouncer 127.0.0.1:56202 --pooler transaction --seed 11 \
    --docs 40 --chunks 300 --duration 90 --cut-min 0.3 --cut-max 1.2
python -m bench.faults.nightly --pooler transaction --out /tmp/faults-nightly --seeds 2   # its own stack
python -m bench.faults.stack down --prefix m546
```

`stack.py up` publishes Postgres on 56201 and the transaction- and session-mode PgBouncers on 56202 and 56203
(127.0.0.1 only; `--pg-port`, `--tx-port`, `--session-port` to move them). The transaction-mode pooler has 8 server
connections, the API's own two workers' pools of 4, so a run measures the product under cuts and not the pooler's
queue; `--pooler-pool 4` is CI's shape, where the API's eight connections share four (the session-mode pooler keeps
PgBouncer's default, as CI's). Each report's `pooler_pool` says which it ran against; the runners' defaults match, and the
proxy and the API take 56204 and 56205 (`--proxy-port`, `--api-port`). Every run writes a schema of its own and
drops it after. Each run's directory (`--out`, default `bench/runs/faults-...`, ignored by git) holds `report.json`,
`history.jsonl`, `server.log` and `pool-waits.jsonl`, and with `--containers <prefix>` the Postgres and PgBouncer
logs too.

The harness's own ledgers (setup, verify-erasure) and the server must hash with the same subject secrets, so
`RECEIPTDB_SUBJECT_SECRET` and `RECEIPTDB_SUBJECT_SECRET_PREVIOUS` (or their `_FILE` forms), when set, are passed to
the server; every other `RECEIPTDB_*` setting of the caller's is left out of its environment.

`--plant NAME` runs the randomized workload with a planted bug (below); `--repeat N` runs a seed N times and prints
how many runs broke something, the seed's reproduction rate. `--fixed-width` gives `doc://fault-0000`-style URIs in
place of the default prefix-colliding ones (`doc://fault-1` beside `doc://fault-10`, which exercise verify-erasure's
boundary match).

The tests: `tests/test_fault_checker.py` is the harness's logic with no database (the checker on hand-made
histories, a read's evidence, the classification, the proxy against a local echo server, the plants' guard) and
runs in the suite. `tests/test_fault_histories.py` is the harness against a real server, every case in both modes
and a short randomized run per mode, opt-in: `make test-fault-histories` (`RECEIPTDB_FAULT_HISTORIES=1`; it starts
and removes its own containers, or uses the ones `RECEIPTDB_FAULT_PG`, `RECEIPTDB_FAULT_BOUNCER_TRANSACTION` and
`RECEIPTDB_FAULT_BOUNCER_SESSION` name; `RECEIPTDB_FAULT_PREFIX` and `RECEIPTDB_FAULT_PORT_BASE` move its containers,
`RECEIPTDB_FAULT_OUT` keeps every case's run; `RECEIPTDB_FAULT_LIFECYCLE_POOLERS` names the modes the lifecycle
operations' cases run in, both by default, to run fewer locally). CI runs it in a job of its own, `fault-histories`
(`ci.yml`), beside the python legs, on ports from 24700: every case in both modes (the 42 took 96 s in a Linux
container at two CPUs), uploading the runs when it fails or is cancelled; the D3 budget is 5 minutes.

`nightly.py` is the scheduled run (`.github/workflows/fault-histories-nightly.yml`, weekly while the repository is
private, nightly in the public one; one job a pooler mode): every deterministic case, a randomized
`erase_vectors_first` run that must break E1 (held, and seen before settling: below), and ten randomized runs (40
documents of 300 chunks, at most 120 s each, alternately CI's cut gaps and dense ones) on seeds drawn from the date,
so each night runs new ones. Every tenth gap of each profile is a lull of 1.5 to 3 s (`--lull-every`, `--lull-min`,
`--lull-max`; `nemesis.schedule`), longer than an erasure and each held open until an erasure commits in it
(`Run.faults`, 15 s at most; the report's `lulls`): without them every dense gap was shorter than one, and no erase
committed under the cuts in either mode, nor under the standard profile's on a loaded host. It writes `summary.json`
and `summary.md` beside every run's directory, and exits 1 on a case not as expected, the plant not caught, a
violation, or a run with no erasure that committed under its cuts (the report's `cut_phase_erases`), naming the seed
and the command to replay it.

## The shape

`receipt serve --workers 2`, pool 4, with `RECEIPTDB_DSN` through `CutProxy` to PgBouncer and
`RECEIPTDB_DIRECT_DSN` straight to Postgres. A cut drops the API's pooled connections while requests are in them;
PgBouncer then drops its server connection and Postgres rolls back whatever was open. Setup, the final read and
verify-erasure use the direct connection; none of the product's code reads the final state.

| File | What it is |
|---|---|
| `history.py` | `History` and `Op`: invoke and complete with monotonic times, faults, `dump`/`load` as JSON lines |
| `proxy.py` | `CutProxy`: `cut()`, the wire-triggered `arm(pattern)`, `partition`, `latency`, `heal` |
| `nemesis.py` | the fault interface (`start(kind, **args)`, `heal()`), its local backend, the seeded `schedule` |
| `client.py` | the API calls each recorded as an operation, `classify` (ok, fail, info), a read's `Evidence` |
| `workload.py` | `ErasureWorkload`: the overlapping families, the operations, the final state over every core table |
| `checker.py` | E0 to E6, one function each, over a history and a final state |
| `lifecycle.py` | the lifecycle cases' workload (one operation's precondition on the erasure workload's data) and R2 to R5 |
| `runner.py`, `server.py` | the run's schema, setup, proxy and server, and the final read and check |
| `report.py` | `report.json` and each violation's slice |
| `poolwatch.py` | at each pool timeout in `server.log`, PgBouncer's `SHOW POOLS`/`SERVERS`/`CLIENTS` and `pg_stat_activity` sampled |
| `commit_cut.py` | the deterministic cases |
| `erasure_cut.py` | the randomized run |
| `nightly.py` | the scheduled run: one mode's cases, the plant run, the date's seeds, the summary |
| `stack.py` | the throwaway containers |
| `plants/sitecustomize.py` | the planted bugs |

## How a completion is read

- `ok`: a 2xx.
- `fail`: a 4xx (the server refused or rolled back and said so, as with 409 `CascadeContention`), or a 504 carrying
  the API's own `{"error": "CascadeTimeout"}`.
- `info`, unknown: a transport error, a client timeout, a 503 (the API answers every lost database connection with
  503 `Unavailable`, after a commit too), or any other 502 or 504 (a gateway's, which says nothing about the database).

An `info` operation may commit after the API answered, so it is concurrent with everything after it and no
invariant reads it as either outcome. A read that isn't a 2xx or a 404 is dropped: reads have nothing at stake.

A read's evidence is which documents' content its response carries, on any path: every text derived from document d
carries d's token, and d's plaintext URI and data subject count too. The response is parsed and every string in it
searched, at any depth (explain's tree is one string with each node's text quoted inside it), and identifiers match on
their boundaries, so `doc://fault-1` is not found in `doc://fault-10`.

## The invariants and their plants

`applied(d)`: an erase of d was `ok`, or d's source record is erased (only d's erasure touches it). A record's
expectation: erased iff some document it descends from is applied, as written otherwise.

| | Invariant | Plant that breaks it |
|---|---|---|
| E0 | A tombstone is empty: no read returns an erased record with its payload | (none: see the plants' docstring; unit-tested) |
| E1 | All or nothing per record, in every per-record table: status, payload, `meta`, URI, origins and subjects hashed, vectors and their durable copies, edges, one `erased` row in `status_history`, the `put_source` event redacted; as written otherwise; no rows in the tables the workload never writes | `erase_vectors_first`, `erase_keeps_vector_store`, `erase_keeps_meta` |
| E2 | Acknowledged is applied: an `ok` erase ⇒ applied, and verify-erasure of its certificate is clean | `erase_keeps_vector_store`, `erase_keeps_meta`, `erase_ack_early` |
| E3 | Failed is not applied: every erase of d `fail` ⇒ d not applied | `fail_after_commit` |
| E4 | No read after: a read invoked after the first `ok` erase of d completed carries nothing of d | `stale_cache` |
| E5 | No resurrection: after a get saw one of d's own records gone, no later read carries anything of d | the asynchronous failover (a later piece) |
| E6 | One erasure, one certificate: at most one `ok` certificate lists records, one erase event counts records iff applied, no record listed twice, a certificate lists only its document's records and leaves out only what another erasure took; the events' counts sum to the erased records and the `ok` certificates list no more | (`erase_no_lock`, a later piece) |

The lifecycle cases (`lifecycle.py`; one operation on document d, so d's scope is every record with d among its
ancestors, the kept version aside for supersede; `applied` read from d's source):

| | Invariant | Plant that breaks it |
|---|---|---|
| R2 | All or nothing per record: the operation's status (or relabel's license) on every in-scope record iff applied, the setup's state otherwise and out of scope; payload, `meta`, subjects, vectors, durable copies and edges unchanged; one `status_history` row of the new status per changed record; one event counting the scope iff applied (relabel: one a committed call); `rederive_queue` and `supersessions` rows only from an applied retract or supersede, and supersede's link to the kept version | `retract_skips_memory`, `relabel_two_txns` |
| R3 | Acknowledged is applied: an `ok` ⇒ applied, and at most one `ok` impact lists records, exactly the scope (each of relabel's lists it) | (unit-tested) |
| R4 | Failed is not applied: every attempt `fail` ⇒ not applied | (unit-tested) |
| R5 | No read after: a get of d's own record invoked after the first `ok` shows the new state; a keyword search after a withdrawal's `ok` returns nothing of d | (unit-tested) |

R1 and R6 (E0's and E5's analogues), concurrent readers, and relabel's reads by the new labels are piece 2's
`withdraw` workload.

The plants load only in a plant run: the harness puts `plants/` on the server's `PYTHONPATH` and names the plant in
`RECEIPTDB_FAULTS_PLANT`; the harness checks the name before it starts the server and the loader refuses an unknown
one at import, so a typo can't pass as a clean run. Nothing in the product imports it, and the wheel doesn't ship
`bench/`. A plant run that passes its checker is a checker bug.

## The deterministic cases (`commit_cut.py`)

Four documents of 50 chunks (each family 59 records with the ones it shares), one erasure, checked by the same
checker. No clock decides where a fault lands, so each case's history is the same on every run.

| Case | Fault | First | Retry | Invariants broken |
|---|---|---|---|---|
| `before-commit` | cut after `DELETE FROM vectors` | `info` | lists the records | none |
| `after-commit` | cut after `COMMIT` | `info` | lists none; `already_erased` names the cut erasure | none |
| `erase_vectors_first` | that plant, cut as before-commit | `info` | | E1 |
| `erase_keeps_vector_store` | that plant | `ok` | | E1, E2 |
| `erase_keeps_meta` | that plant | `ok` | | E1, E2 |
| `erase_ack_early` | that plant | `ok` | | E1, E2, E6 |
| `fail_after_commit` | that plant (no retry: a `fail` is final) | `fail` | | E3 |
| `stale_cache` | that plant, reads before and after | `ok` | | E4 |

Each other lifecycle operation, on the same data with its precondition (supersede: a second version of d, the one
kept; release: d quarantined at setup), checked R2 to R5:

| Case | Fault | First | Retry | Invariants broken |
|---|---|---|---|---|
| `<op>-before-commit` (retract, supersede, quarantine, release, relabel) | cut after its event is sent (`INSERT INTO events`, its transaction's last statement) | `info` | lists the scope; one event counts it | none |
| `<op>-after-commit` (retract, supersede, quarantine, release) | cut after the `COMMIT` message | `info` | lists none; the one event is the cut call's | none |
| `relabel-after-commit` | cut after the `COMMIT` message | `info` | lists the scope again (relabel rewrites it); two events count it, the cut call's and the retry's | none |
| `retract_skips_memory` | that plant | `ok` | | R2 |
| `relabel_two_txns` | that plant, cut as before-commit | `info` | | R2 |

The after-commit cut arms on the whole simple-query message (`commit_cut.COMMIT`: `Q`, its length, `COMMIT`, NUL),
not the word: relabel's cascade sends `CREATE TEMP TABLE ... ON COMMIT DELETE ROWS` inside its transaction. Each case
runs on a fresh server, so no statement it arms on has been executed five times on a connection (psycopg prepares it
then, and its text leaves the wire, `proxy.py`).

A case passes when the armed cut fired, the first completion and the retry are as the table says, and the invariants
broken are exactly those named. `after-commit`'s retry finds nothing left and answers `ok` with no records and
an `already_erased` pointer (#187: `{event, certificate, erased_at, count, by_kind}` from the earlier erase
event); the case requires it and checks it names the document's one erase event that counted records, with its
certificate and count. An empty certificate there is a regression and fails the case. The row's `retry` is
`already: pointer` (`already: empty certificate` beside that failure).

## The randomized run (`erasure_cut.py`)

The `erasure` workload: every document a source with chunks (vectors and durable copies), a summary and a memory under
it, an answer drawing on it and the next document, and a summary comparing it with the one after that with a memory
under that, so records have one or two ancestors two or three levels deep; even documents name a data subject. Two
erasers take the documents in a seeded order, a quarter of them both at once, each document retried once after an
`info`; five readers read every path (get, explain, lineage, vector and keyword search), 70% of the time a document
erased in the last three seconds. The nemesis cuts every connection at seeded times; when the faults end it heals,
and every document no erase answered `ok` or `fail` for is erased again, uncut, until it is settled (`Run.settle`,
within a cap of a request timeout a document), so a run on a slow
machine, whose every erase a cut caught, still has completed erasures for E1 to E6 to check. The seed fixes the data, the
order, the readers' choices and the fault schedule, not the threads' interleaving: a reproducible workload and fault
plan, not a reproducible history.

E1 is read twice: on a snapshot taken once the erasers have stopped and before the settling erases (`Run.before`, one
REPEATABLE READ transaction, checked against the operations completed before it), and on the final state. A tear that
a later erase repairs (a settling erase here, a client's retry in the field) is seen only by the first; the report's
`e1_reads` gives each read's violations and documents, and every violation from the first says "before settling".

`--plant erase_vectors_first` (the nightly's canary) holds its window open, as `erasure_cut.HELD_PLANTS` says:
`RECEIPTDB_FAULTS_PLANT_HOLD` (5 s at most) polls the request's own connection until a cut breaks it, so every erase
under the faults tears its document, and lets go once the faults are over (`RECEIPTDB_FAULTS_PLANT_CALM`, the
harness's marker), so the settling erases run unheld and make each torn document whole. The read before settling sees
every tear: a run that passes is a checker bug, not a cut that missed. With only the final read, the settling erases
had hidden every one (the nightly's first run on main, 2026-11-30: 22 torn, 22 settled, no violation, in both modes).
The nightly counts the canary caught only by the read before settling, and `run_once` refuses a held plant with
`--lull-every` (each lull, waiting for a commit, would wait out the plant's hold).

## The report

`report.json` (`version` 1): `run` (runner, seed, pooler, plant, sizes, commit, options), `ops` by `f:type`,
`faults` by kind, `documents` (erased, intact, partial), `info_erases` (committed, rolled back, unknown: a twin
listed the records first), `reads_after_erase` (E4's denominator), `cut_phase_erases` (the `ok` erases answered between the first cut and the heal), `violations_by_invariant`, and the first 200
`violations`, each with its slice: the operations that show it, every erase attempt of its document, and the faults
within a second either side, and `pool_waits` (the server's pool timeouts: `count`, `samples` and the
`longest_streak`, each sample in `pool-waits.jsonl`). `history.jsonl` is Jepsen's event shape, one JSON object a line; `History.load` reads it
back, so a run can be re-checked. `commit_cut.py` also writes `commit-cut-<pooler>.json`, one row a case.

## The failover pair (`pair.py`, piece 8a)

The local synchronous and asynchronous pair the failover measurement runs on: `pair.compose.yml` (compose
project `nsha`; `pair.py` refuses a project name that doesn't start with it) starts `primary` and `standby` on the
suite's image, `pgvector/pgvector:pg17`, the standby cloned by `pg_basebackup` and streaming, on a Docker network of
its own (`--subnet`, 10.231.63.0/24 by default). `pair.py` sets the mode on the running primary (`sync`:
`synchronous_standby_names = '*'`, that is `FIRST 1 (*)`, with `synchronous_commit = on`, and it waits for
`sync_state = sync`; with one standby and no fallback a commit waits while the standby is gone, as Patroni's
`synchronous_mode_strict`; `async`: no synchronous standby) and makes the faults: `kill` (SIGKILL of the postmaster),
`isolate` and `reconnect` (off the pair's Docker network and back at the same address: a black hole), `pause`, and
`promote` (`pg_promote`, waited for); `timeline(node)` reads a node's timeline. A VIP is a `CutProxy` in the harness's
process (`vip(port, node)`), `repoint`ed to the promoted standby, its live connections reset or (`cut=False`) left on
the old node; `FailoverNemesis` (`nemesis.py`) is the same as `start(kind)` and `heal()`: `kill`, `isolate`,
`promote` (repointing the VIP unless `repoint=False`), `repoint`, and `LocalNemesis`'s proxy kinds on the VIP.

    python -m bench.faults.pair up --mode sync     # primary 127.0.0.1:56300, standby :56301 (the VIP takes :56302)
    python -m bench.faults.pair status
    python -m bench.faults.pair down

`tests/test_failover_pair.py` proves the harness, opt-in: `make test-ha` (`RECEIPTDB_HA_TESTS=1`, Docker; each case
starts and removes its own pair; `RECEIPTDB_HA_PROJECT`, `RECEIPTDB_HA_PORT_BASE`, `RECEIPTDB_HA_IMAGE` and
`RECEIPTDB_HA_SUBNET` move it; `.github/workflows/ha-nightly.yml` runs it on Linux nightly, by hand, and on a pull
request that touches the incarnation, its migrations, `pooling.py`, `replication.py` or this harness, then a short
synchronous `failover.py` run that fails on any acknowledged write or erasure lost). Its four cases:
synchronous, a commit waits in `SyncRep` while the standby is paused and returns after, and every commit that returned
is on the standby after the primary's SIGKILL and the promotion (a writer committing as the kill lands), on timeline
2; the VIP follows the promotion, its live connections reset, `target_session_attrs` picks the writable node, and the
black-holed old primary comes back read-write (the split brain a real failover fences); a VIP not repointed sends a
commit to the old primary, where it waits in `SyncRep` with no standby to confirm it, while the new primary takes
writes; asynchronous, with the standby isolated, commits that returned are gone after the kill and promotion
(deterministic: their WAL never left the primary).

`failover.py` is D2's measurement on the pair: `receipt serve` through the VIP, clients writing sources and erasing
documents, then the primary killed, the standby promoted and the VIP repointed; each run reports what it lost
(acknowledged writes the new primary doesn't have, acknowledged erasures it holds un-erased) and the time from the
kill and from the repoint to the first acknowledged write (`--mode sync|async`, `--lag S` for a standby cut off S
seconds first; its docstring has the rest). The first runs: `bench/results/2026-11-30-failover-pair-laptop/`.

Two limits a case must know. The promoted standby is not synchronous: `set_mode` runs `ALTER SYSTEM` on the primary
after the base backup, so the standby's `synchronous_standby_names` is `''` and, after its promotion, a new primary
with no standby commits locally (a case that wants it strict calls `set_mode("sync", on="standby")` and gets commits
that wait forever, there being no second standby). And no fault cuts only the replication link while both nodes stay
reachable from the host: `isolate` takes the node off the host's reach too. The stand-ins are `pause("standby")` (the
standby stops confirming: a synchronous primary's commits wait in `SyncRep`) and `promote(repoint=False)` (the
standby leaves the primary, which is still serving through a stale VIP).

## Seams

- A workload is a class with `setup(led, rng)`, the operations it generates, `final_state(conn, schema)` and
  `check(history, state, verify)`; piece 2's `withdraw` and `holds` and piece 3's `ingest` are more of them, each with
  its invariants as `checker`-style functions.
- The nemesis is `start(kind, **args)` and `heal()`: piece 5 adds the kills and restarts as kinds of the local
  backend, piece 8a the failover pair, piece 8b a server backend (Toxiproxy and `iptables` over ssh) with the same
  two calls.
- The slice is in every violation; piece 6's shrinker and timeline read `history.jsonl` and the seed.
- `tests/test_fault_histories.py` is what CI's step runs and `nightly.py` what the schedule runs (piece 7); a new
  case in `commit_cut.CASES` or workload joins both.
