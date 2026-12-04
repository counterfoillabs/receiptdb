"""Performance realism (roadmap M2-17): access selectivity, realistic data shapes, and the provenance tax.

    python -m bench.realism [--chunks 200000] [--parts selectivity shapes tax | --parts cascade | --parts levels]
                            [--fanout 100000] [--levels-scale 1.0]
                            [--queries 100] [--k 10] [--out bench/results-realism.json]

selectivity  One corpus whose every source names, in one readers clause, a group at each of five levels, so a
             caller holding one group reads 50%, 10%, 1%, 0.1% or 0.01% of it, plus a Zipf-skewed group (a few
             huge groups, many tiny). For each level: the search path ReceiptDB takes (HNSW with iterative
             scans, or the filter-first exact search under SELECTIVE_ROWS readable embeddings), p50/p95 latency
             and recall@k against the exact answer (computed here, in numpy, over what the caller may read);
             the same through a `meta` filter instead of access (issue hunt H-002); exact search without an
             index for a caller who reads everything, with JIT on and off (FB3-1).
shapes       Callers in 1, 100 and 1,000 groups; Zipf-skewed groups (the largest, a median and a small one);
             small tenants (schemas) next to the large one; lineage 50 derivations deep (derive, explain,
             lineage, retract); one source with `--fanout` chunks and their embeddings (impact preview,
             relabel, retract: the cascades M2-05 bounds); and large label sets (100 readers, 10 egress
             destinations, 20 data subjects per record) against simple ones, for latency and bytes.
tax          The same vectors in a plain pgvector table (id, payload, readers as text[], embedding) with the
             same HNSW parameters: bytes per chunk, index size, RAM to hold table and index per 1M chunks,
             search latency and recall with and without a 1% readers filter, and a write path (20k chunks in
             batches of 1,000: time and WAL bytes per chunk) against ReceiptDB's `derive_many`.
cascade      Alone (`--parts cascade`): the `--fanout` cascade of `shapes` without the corpus, so it can run at a size
             the corpus would not fit beside (bench/run-all.sh's `cascade` step: 10M descendants, roadmap M4-37).
levels       Alone (`--parts levels`): the staged relabel on bench/levels.py's five graph shapes (P38: the realism
             fan-out, it inside a corpus 10x its edges, a 20k stage beside 50x its edges, a deep DAG, a hub), each
             relabel timed, with the levelling statements' time and rows from pg_stat_statements where it is loaded.

Before each timed relabel the cascade and the levels arms reset pg_stat_statements where it is loaded (P38), so its
statements after the run are the relabel's and what follows; `statements_reset` in the JSON says whether it was.

The load settles before the timed arms (roadmap M5-43): a CHECKPOINT after `load()`, or, if the bench's role may not
run one (it needs superuser or pg_checkpoint), a wait for the checkpointer's next checkpoint; `settle` in the JSON
says which, with the checkpointer's counters before the load, after it and before the timed arms, and
their deltas (the load's WAL and checkpoints; the settle's checkpoint buffers written and write/sync time). The cascade
records each phase's own peak memory (`peak_rss`: load, impact preview, relabel, dry run, retract; roadmap M5-31) on
Linux, where /proc/self/clear_refs resets the high-water mark; elsewhere it says it was not measured.

Vectors are the clustered synthetic corpus (bench.bench.Data, 384 dims). Writes `--out` (JSON).
"""

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import numpy as np
import psycopg
from psycopg import sql

from receiptdb import Ledger, Policy
from receiptdb.labels import LICENSE_RANKS, TRUST_LEVELS
from receiptdb.ledger import _corpus_rows, _vec, record_id

from .bench import MODEL, Data, pct
from .harness import recall_summary

LEVELS = {"50%": 2, "10%": 10, "1%": 100, "0.1%": 1_000, "0.01%": 10_000}  # level -> groups at that level
ZIPF_GROUPS = 1_000
PER_SOURCE = 20
PLAIN = "receipt_bench_plain"
FANOUT_SCHEMA = "receipt_bench_fanout"
SCHEMA = "receipt_bench_realism"
TV, LR = TRUST_LEVELS["verified"], LICENSE_RANKS["internal"]


def group(level: str, i: int) -> str:
    return f"group:p{level.rstrip('%').replace('.', '_')}_{i}"


class Corpus:
    """The vectors and, per chunk, its source's rank (which groups it belongs to) and Zipf group."""

    def __init__(self, data: Data, n: int, rng: np.random.Generator):
        self.n, self.vecs = n, data.sample(n)
        n_sources = n // PER_SOURCE
        self.source_rank = rng.permutation(n_sources)
        weights = 1.0 / np.arange(1, ZIPF_GROUPS + 1) ** 1.1
        self.source_zipf = rng.choice(ZIPF_GROUPS, n_sources, p=weights / weights.sum())
        self.rank = np.repeat(self.source_rank, PER_SOURCE)[:n]
        self.zipf = np.repeat(self.source_zipf, PER_SOURCE)[:n]

    def clause(self, s: int, extra: int = 0) -> list[str]:
        r = int(self.source_rank[s])
        return ([group(level, r % m) for level, m in LEVELS.items()] + [f"group:z{int(self.source_zipf[s])}"]
                + [f"group:x{j}" for j in range(extra)])

    def readable(self, level: str) -> np.ndarray:
        return self.rank % LEVELS[level] == 0

    def truth(self, q: np.ndarray, mask: np.ndarray, k: int) -> list[str]:
        idx = np.flatnonzero(mask)
        if not len(idx):
            return []
        scores = self.vecs[idx] @ q
        top = idx[np.argsort(-scores)[:k]]
        return [f"c{i}" for i in top]


def load(led: Ledger, corpus: Corpus, n: int | None = None, extra_readers: int = 0, egress: int = 0,
         subjects: int = 0) -> None:
    """COPY `n` chunks (default all) into the ledger, source -> chunk -> embedding, as the API writes them."""
    n = n or corpus.n
    labels = {"trust": TRUST_LEVELS["verified"], "license": "internal", "rank": LICENSE_RANKS["internal"]}
    eg = json.dumps([[f"dest{j}" for j in range(egress)]]) if egress else "[]"
    with led.conn.transaction(), led.conn.cursor() as cur:  # three streaming passes: nothing held in memory
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated,"
                      " pii, origins, embedding_model, acl, egress, subjects, meta) FROM STDIN") as copy:
            for s in range(n // PER_SOURCE):
                uri, sid = f"bench://src/{s}", f"s{s}"
                acl = json.dumps([corpus.clause(s, extra_readers)])
                subj = [f"person:{s}-{j}" for j in range(subjects)]
                r = int(corpus.source_rank[s])
                meta = json.dumps({f"m{m}": str(r % m) for m in LEVELS.values()})
                copy.write_row((sid, "source", f"source {s}", uri, "source", labels["trust"], labels["license"],
                                labels["rank"], False, False, [uri], None, acl, eg, subj, "{}"))
                for i in range(s * PER_SOURCE, (s + 1) * PER_SOURCE):
                    copy.write_row((f"c{i}", "chunk", f"chunk {i} text", None, "bench:split@1", labels["trust"],
                                    labels["license"], labels["rank"], False, False, [uri], None, acl, eg, subj, meta))
                    copy.write_row((f"e{i}", "embedding", "", None, f"embed:{MODEL}", labels["trust"],
                                    labels["license"], labels["rank"], False, False, [uri], MODEL, acl, eg, subj, "{}"))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for i in range(n - n % PER_SOURCE):
                copy.write_row((f"c{i}", f"s{i // PER_SOURCE}"))
                copy.write_row((f"e{i}", f"c{i}"))
        with cur.copy("COPY vectors (id, model, embedding) FROM STDIN") as copy:
            for i in range(n - n % PER_SOURCE):
                copy.write_row((f"e{i}", MODEL, _vec(corpus.vecs[i].tolist())))
        cur.execute("INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (MODEL,))
    led.conn.execute("ANALYZE records; ANALYZE vectors; ANALYZE edges")


def checkpoint_counters(conn) -> dict:
    """The checkpointer's cumulative counters now (PG17's pg_stat_checkpointer; PG16's pg_stat_bgwriter, which held
    them before), the background writer's, and the WAL position, so two snapshots show a load's tail."""
    conn.execute("SELECT pg_stat_clear_snapshot()")  # a fresh read, whatever stats_fetch_consistency says
    pg17 = conn.execute("SELECT to_regclass('pg_catalog.pg_stat_checkpointer') IS NOT NULL AS v").fetchone()["v"]
    out = {"view": "pg_stat_checkpointer" if pg17 else "pg_stat_bgwriter"}
    if pg17:
        out["checkpointer"] = conn.execute("SELECT to_jsonb(c) - 'stats_reset' AS r FROM pg_stat_checkpointer c").fetchone()["r"]
    out["bgwriter"] = conn.execute("SELECT to_jsonb(b) - 'stats_reset' AS r FROM pg_stat_bgwriter b").fetchone()["r"]
    out["wal_lsn_bytes"] = int(conn.execute("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn AS b").fetchone()["b"])
    return out


def counters_delta(a: dict, b: dict) -> dict:
    """What happened between two `checkpoint_counters` snapshots: WAL written, checkpoints begun (timed and
    requested), and the checkpoints' buffers written and write and sync time (counted when a checkpoint ends)."""
    if "checkpointer" in a:
        keys = {"checkpoints_timed": "num_timed", "checkpoints_requested": "num_requested",
                "buffers_written": "buffers_written", "write_time_ms": "write_time", "sync_time_ms": "sync_time"}
        x, y = a["checkpointer"], b["checkpointer"]
    else:
        keys = {"checkpoints_timed": "checkpoints_timed", "checkpoints_requested": "checkpoints_req",
                "buffers_written": "buffers_checkpoint", "write_time_ms": "checkpoint_write_time",
                "sync_time_ms": "checkpoint_sync_time"}
        x, y = a["bgwriter"], b["bgwriter"]
    out = {"wal_bytes": b["wal_lsn_bytes"] - a["wal_lsn_bytes"]}
    out.update({k: round(float(y[v]) - float(x[v]), 1) if k.endswith("_ms") else int(y[v]) - int(x[v])
                for k, v in keys.items()})
    return out


def last_checkpoint_redo(conn) -> int:
    """The redo position of the last completed checkpoint, in bytes (pg_control_checkpoint: no privilege needed)."""
    return int(conn.execute("SELECT redo_lsn - '0/0'::pg_lsn AS b FROM pg_control_checkpoint()").fetchone()["b"])


def settle(conn, after_load: dict, poll_s: float = 1.0, limit_s: float | None = None) -> dict:
    """Let a load's dirty buffers reach disk before the timed arms (M5-43): a CHECKPOINT; if the role may not run
    one (superuser or pg_checkpoint), wait for the checkpointer: until a completed checkpoint's redo position is past
    the load's last WAL, that checkpoint having begun after the load and so written its buffers. checkpoint_timeout,
    spread by its completion target, bounds the wait. Returns how it settled and how long it took."""
    t = time.perf_counter()
    try:
        conn.execute("CHECKPOINT")
        return {"how": "CHECKPOINT", "settle_s": round(time.perf_counter() - t, 1)}
    except psycopg.errors.InsufficientPrivilege as e:
        refused = str(e).strip().splitlines()[0][:200]
    if limit_s is None:
        row = conn.execute("SELECT (SELECT setting::float FROM pg_settings WHERE name = 'checkpoint_timeout') AS timeout, "
                           "(SELECT setting::float FROM pg_settings WHERE name = 'checkpoint_completion_target') AS target"
                           ).fetchone()
        limit_s = row["timeout"] * (1 + row["target"]) + 30
    how = f"waited for the checkpointer (CHECKPOINT refused: {refused})"
    while time.perf_counter() - t < limit_s:
        if last_checkpoint_redo(conn) >= after_load["wal_lsn_bytes"]:
            return {"how": how, "settle_s": round(time.perf_counter() - t, 1)}
        time.sleep(poll_s)
    return {"how": how + f"; gave up after {limit_s:.0f} s, the load's tail may be in the timed arms",
            "settle_s": round(time.perf_counter() - t, 1)}


class PhaseMemory:
    """Each phase's own peak resident memory (M5-31): Linux's VmHWM, reset to the current RSS at a phase's start by
    writing 5 to /proc/self/clear_refs, read at its end. Elsewhere (or if the reset is refused) `skip` says why."""

    def __init__(self, proc: Path = Path("/proc/self")):
        self.proc, self.skip = proc, None
        if not sys.platform.startswith("linux") and proc == Path("/proc/self"):
            self.skip = f"not measured: needs Linux's /proc/self/clear_refs (this is {sys.platform})"
        else:
            try:
                self._reset()
                self._status()
            except OSError as e:
                self.skip = f"not measured: {type(e).__name__}: {e}"
        self.phases: dict = {}

    def _reset(self) -> None:
        with open(self.proc / "clear_refs", "w") as f:
            f.write("5")

    def _status(self) -> dict:
        out = {}
        for line in (self.proc / "status").read_text().splitlines():
            key, _, value = line.partition(":")
            if key in ("VmRSS", "VmHWM"):
                out[key] = int(value.split()[0]) * 1024  # kB
        return out

    def start(self, phase: str) -> None:
        if self.skip:
            return
        self._reset()
        self.phases[phase] = {"start_mb": round(self._status()["VmRSS"] / 2**20)}

    def end(self, phase: str) -> None:
        if self.skip or phase not in self.phases:
            return
        row = self.phases[phase]
        row["peak_mb"] = round(self._status()["VmHWM"] / 2**20)
        row["rise_mb"] = row["peak_mb"] - row["start_mb"]

    def result(self):
        return self.skip or self.phases


def timed(search, qs: list[np.ndarray], truths: list[list[str]] | None = None, k: int = 10) -> dict:
    """p50/p95 latency of `search(q) -> ids` over `qs`, and recall@k against `truths` when given."""
    search(qs[0].tolist())  # warm up (and the selectivity cache)
    lat, recall = [], []
    for j, q in enumerate(qs):
        t = time.perf_counter()
        got = search(q.tolist())
        lat.append(1000 * (time.perf_counter() - t))
        if truths is not None and truths[j]:
            recall.append(len(set(got) & set(truths[j])) / len(truths[j]))
    out = {"p50_ms": round(pct(lat, 50), 2), "p95_ms": round(pct(lat, 95), 2)}
    if recall:
        out.update(recall_summary(recall, min(k, len(truths[0]) or k)))
    return out


def reset_statements(conn) -> bool:
    """pg_stat_statements_reset() where the extension is installed and the role may run it (P38); False otherwise."""
    try:
        if not conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements'").fetchone():
            return False
        conn.execute("SELECT pg_stat_statements_reset()")
        return True
    except psycopg.Error:
        return False


def level_statements(conn) -> list[dict]:
    """The staged relabel's levelling statements in pg_stat_statements (P38), or [] where it isn't loaded: the walk's
    statement a depth, which levels each row as it stages it, and the verification of its levels (M5-54), and C2's
    frontier statements and reset where the verification fails."""
    try:
        return [dict(r) for r in conn.execute(
            "SELECT round((total_exec_time / 1000)::numeric, 3)::float AS s, calls, rows, "
            "left(regexp_replace(query, '\\s+', ' ', 'g'), 120) AS query FROM pg_stat_statements "
            "WHERE query LIKE '%SET level%' OR query LIKE 'INSERT INTO \"_stage_cascade%edges%' "
            "OR query LIKE '%c.level <= p.level%' ORDER BY total_exec_time DESC")]
    except psycopg.Error:
        return []


def relabel_fresh(schema: str, uri: str, labels: dict, reason: str) -> dict:
    """A relabel in a session of its own, opened for it (M5-54): the load's session may have used a temporary table,
    which fixes `temp_buffers` before the staged relabel can size it. Returns the impact's count and passes, whether the
    session was fresh, the `temp_buffers` the relabel aimed for (None where it raises nothing) and the size the
    session's buffers were fixed at, probed after it (Postgres refuses any other size from then on)."""
    led = Ledger.connect(schema=schema)
    try:
        out: dict = {"fresh_session": led.conn.execute("SELECT pg_my_temp_schema() = 0 AS f").fetchone()["f"],
                     "temp_buffers_setting": led.conn.execute("SHOW temp_buffers").fetchone()["temp_buffers"],
                     "temp_buffers_target": led._temp_buffers_target()}
        impact = led.relabel(uri, labels, reason)
        out.update(count=impact.count, passes=impact.passes)
        size = out["temp_buffers_target"] or out["temp_buffers_setting"]
        try:
            with led.conn.transaction(force_rollback=True):
                led.conn.execute("SELECT set_config('temp_buffers', %s, true)", (size,))
            out["temp_buffers_fixed_at"] = size
        except psycopg.errors.InvalidParameterValue:
            out["temp_buffers_fixed_at"] = "not the target (fixed earlier in the session)"
        return out
    finally:
        led.close()


def levels(scale: float) -> dict:
    """The staged relabel on each of bench/levels.py's shapes (P38): the cascade's size, the relabel's time and the
    levelling statements' share."""
    from . import levels as shapes
    out = {}
    for shape in shapes.SHAPES:
        led = Ledger.connect(schema="receipt_bench_levels")
        led.init_schema(reset=True)
        size = shapes.build(led, shape, scale)
        reset = reset_statements(led.conn)
        t = time.perf_counter()
        try:
            size["relabel_session"] = relabel_fresh(led.schema(), shapes.URI, {"readers": ["group:legal"]}, "bench")
            size["relabel_s"] = round(time.perf_counter() - t, 2)
        except Exception as e:  # report a shape that fails instead of stopping the run
            size["relabel_error"] = f"{type(e).__name__}: {str(e)[:200]}"
        size["statements_reset"] = reset
        size["levelling"] = level_statements(led.conn) if reset else []
        out[shape] = size
        print(json.dumps({shape: size}), flush=True)
        led.conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(led.schema())))
        led.close()
    return out


def once_ms(fn, repeat: int = 5) -> float:
    """Median of `repeat` runs of `fn()`, in ms (after one warm-up)."""
    fn()
    lat = []
    for _ in range(repeat):
        t = time.perf_counter()
        fn()
        lat.append(1000 * (time.perf_counter() - t))
    return round(pct(lat, 50), 2)


def ids(hits) -> list[str]:
    return [h.record_id for h in hits]


def sizes(conn, schema: str, tables: list[str]) -> dict:
    """Bytes of each table with its indexes and TOAST, and of its indexes alone."""
    out = {}
    for t in tables:
        rel = f"{schema}.{t}"
        out[t] = conn.execute("SELECT pg_total_relation_size(%s::regclass) AS total, "
                              "pg_indexes_size(%s::regclass) AS idx", (rel, rel)).fetchone()
    return out


def selectivity(led: Ledger, corpus: Corpus, qs: list[np.ndarray], k: int) -> dict:
    out: dict = {"levels": {}}
    callers = {level: Policy(principals=(group(level, 0),)) for level in LEVELS}
    truths = {level: [corpus.truth(q, corpus.readable(level), k) for q in qs] for level in LEVELS}
    everyone = Policy(principals=(group("50%", 0), group("50%", 1)))
    out["no index, reads everything (exact)"] = timed(lambda q: ids(led.search_vector(q, MODEL, everyone, k)), qs[:20])
    led.conn.execute("SET jit = off")
    out["no index, reads everything (exact), jit off"] = timed(
        lambda q: ids(led.search_vector(q, MODEL, everyone, k)), qs[:20])
    led.conn.execute("RESET jit")
    for level in LEVELS:
        out["levels"][level] = {"readable_chunks": int(corpus.readable(level).sum()),
                                "no index (exact)": timed(lambda q: ids(led.search_vector(q, MODEL, callers[level], k)),
                                                          qs[:20], truths[level][:20], k)}
    t = time.perf_counter()
    out["index"] = led.create_ann_index(MODEL, corpus.vecs.shape[1], concurrently=False)
    out["index"]["build_s"] = round(time.perf_counter() - t, 1)
    vectors = _corpus_rows(led._search_cfg(MODEL), MODEL)  # what the search's threshold reads (GH-17)
    for level in LEVELS:
        pol = callers[level]
        row = out["levels"][level]
        row["path"] = "filter-first exact" if led._few_readable(pol, MODEL, None, vectors) else "HNSW, iterative scan"
        row["HNSW present"] = timed(lambda q: ids(led.search_vector(q, MODEL, pol, k)), qs, truths[level], k)
        meta = {f"m{LEVELS[level]}": "0"}
        bypass = Policy(bypass_acl=True)
        row["meta filter instead"] = {
            "path": "filter-first exact" if led._few_readable(bypass, MODEL, meta, vectors) else "HNSW, iterative scan",
            **timed(lambda q: ids(led.search_vector(q, MODEL, bypass, k, meta=meta)), qs, truths[level], k)}
        print(json.dumps({level: row}), flush=True)
    out["HNSW, reads everything"] = timed(lambda q: ids(led.search_vector(q, MODEL, everyone, k)), qs,
                                          [corpus.truth(q, np.ones(corpus.n, bool), k) for q in qs], k)
    return out


def shapes(led: Ledger, corpus: Corpus, qs: list[np.ndarray], k: int, args) -> dict:
    """Run after `selectivity` (the corpus is loaded and indexed)."""
    out: dict = {}
    one = group("1%", 0)
    for n_groups in (1, 100, 1000):
        pol = Policy(principals=(one, *(f"group:other{j}" for j in range(n_groups - 1))))
        out[f"caller in {n_groups} groups (reads 1%)"] = timed(lambda q: ids(led.search_vector(q, MODEL, pol, k)), qs[:50])
    counts = np.bincount(corpus.zipf, minlength=ZIPF_GROUPS)
    order = [g for g in np.argsort(-counts) if counts[g]]  # groups that have records, largest first
    for name, g in (("largest", order[0]), ("median", order[len(order) // 2]), ("small", order[int(len(order) * 0.95)])):
        pol = Policy(principals=(f"group:z{int(g)}",))
        mask = corpus.zipf == g
        out[f"Zipf group, {name}"] = {"readable_chunks": int(mask.sum()),
                                      **timed(lambda q: ids(led.search_vector(q, MODEL, pol, k)), qs[:50],
                                              [corpus.truth(q, mask, k) for q in qs[:50]], k)}

    # Tenants: small schemas next to the large one (each its own schema, as Enterprise tenants are).
    rng = np.random.default_rng(1)
    small_n = max(1_000, corpus.n // 1_000)
    tenants = []
    for t in range(args.tenants):
        tl = Ledger.connect(schema=f"receipt_bench_tenant{t}")
        tl.init_schema(reset=True)
        load(tl, Corpus(Data("clustered", corpus.vecs.shape[1], rng), small_n, rng))
        tenants.append(tl)
    pol = Policy(principals=(group("50%", 0), group("50%", 1)))
    out[f"small tenant ({small_n:,} chunks) next to {args.tenants - 1} others and the large one"] = timed(
        lambda q: ids(tenants[0].search_vector(q, MODEL, pol, k)), qs[:50])
    out[f"large tenant ({corpus.n:,} chunks), same caller"] = timed(lambda q: ids(led.search_vector(q, MODEL, pol, k)), qs[:50])
    for tl in tenants:
        tl.conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(tl.schema())))
        tl.close()

    # Listings (issue hunt FB3-4): keyset pages, and a document's records newest first.
    deep = led.conn.execute("SELECT id FROM records ORDER BY created_at DESC, id DESC OFFSET %s LIMIT 1",
                            (corpus.n,)).fetchone()["id"]
    out["listings"] = {"first page of 50_ms": once_ms(lambda: led.list_records(limit=50)),
                       f"page of 50 after {corpus.n:,} records_ms": once_ms(lambda: led.list_records(after=deep, limit=50)),
                       "a document with 41 records, newest 50_ms": once_ms(
                           lambda: led.list_records(uri=f"bench://src/{corpus.n // PER_SOURCE // 2}", limit=50))}
    out["lineage depth 50"] = deep_lineage(50)
    out[f"fan-out {args.fanout:,}"] = fan_out(args.fanout, corpus.vecs.shape[1])
    out["large label sets"] = large_labels(corpus, qs, k, min(corpus.n, args.labels_chunks))
    return out


def deep_lineage(depth: int) -> dict:
    led = Ledger.connect(schema="receipt_bench_deep")
    led.init_schema(reset=True)
    labels = {"trust": "verified", "license": "internal", "readers": ["group:a", "group:b"]}
    rid = led.put_source("root document", "bench://deep", labels)
    lat = []
    for d in range(depth):
        t = time.perf_counter()
        rid = led.derive("summary", f"level {d + 1}", [rid], f"bench:summarise@{d}", {"pii": d % 7 == 0})
        lat.append(1000 * (time.perf_counter() - t))
    out = {"derive_ms_p50": round(pct(lat, 50), 2), "derive_ms_at_depth": round(lat[-1], 2)}
    for name, fn in (("explain_ms", lambda: led.explain(rid, exact=True)),
                     ("lineage_ms", lambda: led.lineage(rid, exact=True))):
        t = time.perf_counter()
        fn()
        out[name] = round(1000 * (time.perf_counter() - t), 2)
    t = time.perf_counter()
    impact = led.retract("bench://deep", "bench")
    out["retract_root_ms"] = round(1000 * (time.perf_counter() - t), 2)
    out["retracted"] = impact.count
    led.close()
    return out


def fan_out(n: int, dim: int) -> dict:
    """One source with `n` chunks, each with an embedding: 2n descendants."""
    led = Ledger.connect(schema=FANOUT_SCHEMA)
    led.init_schema(reset=True)
    rng = np.random.default_rng(2)
    uri = "bench://fanout"
    mem = PhaseMemory()
    mem.start("load")
    t = time.perf_counter()
    with led.conn.transaction(), led.conn.cursor() as cur:
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated,"
                      " pii, origins, embedding_model, acl) FROM STDIN") as copy:
            copy.write_row(("s0", "source", "the big document", uri, "source", TV, "internal", LR, False, False, [uri],
                            None, "[]"))
            for i in range(n):
                copy.write_row((f"c{i}", "chunk", f"chunk {i}", None, "bench:split@1", TV, "internal", LR, False, False,
                                [uri], None, "[]"))
                copy.write_row((f"e{i}", "embedding", "", None, f"embed:{MODEL}", TV, "internal", LR, False, False,
                                [uri], MODEL, "[]"))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for i in range(n):
                copy.write_row((f"c{i}", "s0"))
                copy.write_row((f"e{i}", f"c{i}"))
        with cur.copy("COPY vectors (id, model, embedding) FROM STDIN") as copy:
            for start in range(0, n, 50_000):
                for j, v in enumerate(Data("uniform", dim, rng).sample(min(50_000, n - start))):
                    copy.write_row((f"e{start + j}", MODEL, _vec(v.tolist())))
    led.conn.execute("ANALYZE records; ANALYZE edges")
    out: dict = {"descendants": 2 * n, "load_s": round(time.perf_counter() - t, 1)}
    mem.end("load")
    out[f"list newest 50 of the document's {2 * n + 1:,} records_ms"] = once_ms(lambda: led.list_records(uri=uri, limit=50))
    # Each phase's own peak (the step's /usr/bin/time figure is the whole process's, the load's build included).
    out["peak_rss"] = mem.result()
    for name, fn in (("impact_preview", lambda: led.impact_preview(uri)),
                     ("relabel", lambda: out.__setitem__("relabel_session", relabel_fresh(
                         led.schema(), uri, {"readers": ["group:legal"]}, "bench"))),
                     ("retract, dry run", lambda: led.retract(uri, "bench", dry_run=True)),
                     ("retract", lambda: led.retract(uri, "bench"))):
        mem.start(name)
        if name == "relabel":
            out["statements_reset"] = reset_statements(led.conn)  # P38: the statements after are the relabel's on
        t = time.perf_counter()
        try:
            fn()
            out[f"{name}_s"] = round(time.perf_counter() - t, 2)
        except Exception as e:  # report a cascade that fails (a timeout, memory) instead of stopping the run
            out[f"{name}_error"] = f"{type(e).__name__}: {str(e)[:200]}"
        mem.end(name)
        print(json.dumps({"fan-out": out}), flush=True)
    led.conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(led.schema())))
    led.close()
    return out


def large_labels(corpus: Corpus, qs: list[np.ndarray], k: int, n: int) -> dict:
    """The first `n` chunks of the corpus with simple labels and with large ones, side by side."""
    out = {}
    for name, extra in (("simple (6 readers)", {}),
                        ("large (106 readers, 10 egress destinations, 20 subjects)",
                         {"extra_readers": 100, "egress": 10, "subjects": 20})):
        led = Ledger.connect(schema="receipt_bench_labels")
        led.init_schema(reset=True)
        load(led, corpus, n, **extra)
        led.create_ann_index(MODEL, corpus.vecs.shape[1], concurrently=False)
        pol = Policy(principals=(group("10%", 0),), destination="dest3" if extra else None)
        records = sizes(led.conn, "receipt_bench_labels", ["records"])["records"]
        out[name] = {"records_bytes_per_chunk": round(records["total"] / n),
                     "HNSW, reads 10%": timed(lambda q: ids(led.search_vector(q, MODEL, pol, k)), qs[:50])}
        led.conn.execute("DROP SCHEMA receipt_bench_labels CASCADE")
        led.close()
    return out


def tax(led: Ledger, corpus: Corpus, qs: list[np.ndarray], k: int, index: dict, ingest: int) -> dict:
    """Plain pgvector with the same vectors and HNSW parameters, against ReceiptDB (run after `selectivity`)."""
    conn = led.conn
    dim = corpus.vecs.shape[1]
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {s} CASCADE; CREATE SCHEMA {s}").format(s=sql.Identifier(PLAIN)))
    conn.execute(sql.SQL("CREATE TABLE {}.chunks (id text PRIMARY KEY, payload text NOT NULL, readers text[] NOT NULL, "
                         "embedding vector({}) NOT NULL)").format(sql.Identifier(PLAIN), sql.Literal(dim)))
    t = time.perf_counter()
    with conn.transaction(), conn.cursor() as cur:
        with cur.copy(sql.SQL("COPY {}.chunks FROM STDIN").format(sql.Identifier(PLAIN))) as copy:
            for i in range(corpus.n):
                copy.write_row((f"c{i}", f"chunk {i} text", corpus.clause(i // PER_SOURCE), _vec(corpus.vecs[i].tolist())))
    load_s = time.perf_counter() - t
    conn.execute(sql.SQL("ANALYZE {}.chunks").format(sql.Identifier(PLAIN)))
    t = time.perf_counter()
    with conn.transaction():  # the server's maintenance_work_mem, as ReceiptDB's build above used
        conn.execute(sql.SQL("CREATE INDEX ON {}.chunks USING hnsw (embedding vector_cosine_ops) "
                             "WITH (m = {}, ef_construction = {})").format(
            sql.Identifier(PLAIN), sql.Literal(index["m"]), sql.Literal(index["ef_construction"])))
    plain_build = time.perf_counter() - t
    ef = int(index.get("ef_search") or 100)

    def plain(q, readers=None):
        with conn.transaction(force_rollback=True):
            conn.execute("SELECT set_config('hnsw.iterative_scan', 'strict_order', true), "
                         "set_config('hnsw.ef_search', %s, true)", (str(ef),))
            where = sql.SQL("WHERE readers && %(r)s::text[] ") if readers else sql.SQL("")
            return [r["id"] for r in conn.execute(
                sql.SQL("SELECT id FROM {}.chunks {}ORDER BY embedding <=> %(q)s::vector LIMIT %(k)s").format(
                    sql.Identifier(PLAIN), where), {"q": _vec(q), "k": k, "r": readers}).fetchall()]

    everyone = Policy(principals=(group("50%", 0), group("50%", 1)))
    one_pct = Policy(principals=(group("1%", 0),))
    all_truth = [corpus.truth(q, np.ones(corpus.n, bool), k) for q in qs]
    pct_truth = [corpus.truth(q, corpus.readable("1%"), k) for q in qs]
    schema = led.schema()
    rdb = sizes(conn, schema, ["records", "edges", "vectors"])
    pl = sizes(conn, PLAIN, ["chunks"])["chunks"]
    rdb_total = sum(v["total"] for v in rdb.values())
    per_m = 1_000_000 / corpus.n
    out = {
        "chunks": corpus.n,
        "storage": {
            "plain pgvector": {"bytes_per_chunk": round(pl["total"] / corpus.n), "index_bytes_per_chunk": round(pl["idx"] / corpus.n),
                               "GB_per_1M_chunks": round(pl["total"] * per_m / 1e9, 2)},
            "ReceiptDB": {"bytes_per_chunk": round(rdb_total / corpus.n),
                          "by_table_bytes_per_chunk": {t: round(v["total"] / corpus.n) for t, v in rdb.items()},
                          "GB_per_1M_chunks": round(rdb_total * per_m / 1e9, 2)},
            "note": "RAM to keep the working set cached is roughly the vectors' HNSW index plus the rows a search "
                    "touches; GB_per_1M_chunks is the whole footprint, an upper bound",
        },
        "load": {"plain pgvector COPY_s": round(load_s, 1), "plain pgvector HNSW build_s": round(plain_build, 1),
                 "ReceiptDB HNSW build_s": index.get("build_s")},
        "search": {
            "plain pgvector, no filter": timed(plain, qs, all_truth, k),
            "ReceiptDB, reads everything": timed(lambda q: ids(led.search_vector(q, MODEL, everyone, k)), qs, all_truth, k),
            "plain pgvector, readers filter 1%": timed(lambda q: plain(q, [group("1%", 0)]), qs, pct_truth, k),
            "ReceiptDB, reads 1%": timed(lambda q: ids(led.search_vector(q, MODEL, one_pct, k)), qs, pct_truth, k),
        },
        "write path": write_path(conn, dim, ingest),
    }
    conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(PLAIN)))
    return out


def write_path(conn, dim: int, n: int, batch: int = 1_000) -> dict:
    """`n` chunks in batches of `batch`, each batch one transaction, on empty tables without an HNSW index
    (the index's cost is the same on both sides): time and WAL bytes per chunk. Each side starts right after
    a CHECKPOINT, so both pay the same full-page images (without it, WAL varied by half between runs)."""
    rng = np.random.default_rng(3)
    vecs = Data("uniform", dim, rng).sample(n)

    def wal() -> int:
        return int(conn.execute("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn AS b").fetchone()["b"])

    out = {}
    conn.execute(sql.SQL("CREATE TABLE {}.ingest (id text PRIMARY KEY, payload text NOT NULL, readers text[] NOT NULL, "
                         "embedding vector({}) NOT NULL)").format(sql.Identifier(PLAIN), sql.Literal(dim)))
    conn.execute("CHECKPOINT")
    w, t = wal(), time.perf_counter()
    for start in range(0, n, batch):
        with conn.transaction(), conn.cursor() as cur:
            cur.executemany(sql.SQL("INSERT INTO {}.ingest VALUES (%s, %s, %s, %s::vector)").format(sql.Identifier(PLAIN)),
                            [(f"i{i}", f"chunk {i}", ["group:a"], _vec(vecs[i].tolist()))
                             for i in range(start, min(start + batch, n))])
    out["plain pgvector"] = {"ms_per_chunk": round(1000 * (time.perf_counter() - t) / n, 3),
                             "WAL_bytes_per_chunk": round((wal() - w) / n)}
    led = Ledger.connect(schema="receipt_bench_ingest")
    led.init_schema(reset=True)
    conn.execute("CHECKPOINT")
    w, t = wal(), time.perf_counter()
    for start in range(0, n, batch):
        src = led.put_source(f"doc {start} {uuid.uuid4()}", f"bench://ingest/{start}",
                             {"trust": "verified", "license": "internal", "readers": ["group:a"]})
        items = []
        for i in range(start, min(start + batch, n)):
            text = f"chunk {i}"
            cid = record_id("chunk", text, [src], "bench:split@1", None)
            items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"})
            items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                          "embedding": vecs[i].tolist(), "embedding_model": MODEL})
        led.derive_many(items)
    out["ReceiptDB derive_many"] = {"ms_per_chunk": round(1000 * (time.perf_counter() - t) / n, 3),
                                    "WAL_bytes_per_chunk": round((wal() - w) / n)}
    led.conn.execute("DROP SCHEMA receipt_bench_ingest CASCADE")
    led.close()
    return out


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunks", type=int, default=200_000)
    ap.add_argument("--parts", nargs="+", default=["selectivity", "shapes", "tax"],
                    choices=["selectivity", "shapes", "tax", "cascade", "levels"])
    ap.add_argument("--queries", type=int, default=100)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--fanout", type=int, default=100_000, help="chunks under one source (2x descendants)")
    ap.add_argument("--tenants", type=int, default=20, help="small tenant schemas for the skew check")
    ap.add_argument("--labels-chunks", type=int, default=100_000, help="corpus size for the large-label comparison")
    ap.add_argument("--ingest", type=int, default=20_000, help="chunks for the write-path comparison")
    ap.add_argument("--levels-scale", type=float, default=1.0, help="--parts levels: the shapes' size (1.0: full)")
    ap.add_argument("--out", default="bench/results-realism.json")
    args = ap.parse_args(argv)
    if "levels" in args.parts:
        if args.parts != ["levels"]:
            ap.error("--parts levels runs alone")
        results = {"levels": levels(args.levels_scale)}
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2, default=str)
        print(json.dumps(results, indent=2, default=str))
        return
    if "cascade" in args.parts:
        if args.parts != ["cascade"]:
            ap.error("--parts cascade runs alone (`shapes` has the cascade at --fanout already)")
        results = {f"fan-out {args.fanout:,}": fan_out(args.fanout, 384)}
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2, default=str)
        print(json.dumps(results, indent=2, default=str))
        return
    rng = np.random.default_rng(0)
    data = Data("clustered", 384, rng)
    corpus = Corpus(data, args.chunks - args.chunks % PER_SOURCE, rng)
    qs = list(data.sample(args.queries))
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    before_load = checkpoint_counters(led.conn)
    t = time.perf_counter()
    load(led, corpus)
    load_s = round(time.perf_counter() - t, 1)
    after_load = checkpoint_counters(led.conn)
    # M5-43: the timed arms measure search, not the load's checkpoint and disk writes.
    settled = settle(led.conn, after_load)
    before_arms = checkpoint_counters(led.conn)
    settled.update({"during the load": counters_delta(before_load, after_load),
                    "during the settle": counters_delta(after_load, before_arms),
                    "before load": before_load, "after load": after_load, "before the timed arms": before_arms})
    print(json.dumps({"settle": {k: settled[k] for k in ("how", "settle_s", "during the load", "during the settle")}}),
          flush=True)
    results: dict = {"chunks": corpus.n, "k": args.k, "queries": args.queries, "load_s": load_s, "settle": settled,
                     "versions": led.conn.execute("SELECT version() AS pg, extversion AS pgvector FROM pg_extension "
                                                  "WHERE extname = 'vector'").fetchone()}
    # Selectivity builds the index the other parts use, so it always runs first (its output is kept only if asked).
    sel = selectivity(led, corpus, qs, args.k)
    if "selectivity" in args.parts:
        results["selectivity"] = sel
    if "shapes" in args.parts:
        results["shapes"] = shapes(led, corpus, qs, args.k, args)
    if "tax" in args.parts:
        results["provenance tax"] = tax(led, corpus, qs, args.k, sel["index"], args.ingest)
    with open(args.out, "w") as f:
        json.dump(results, f, indent=2, default=str)
    print(json.dumps(results, indent=2, default=str))
    led.close()


if __name__ == "__main__":
    main()
