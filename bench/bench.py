"""ReceiptDB micro-benchmarks. Usage: python -m bench.bench [--sizes 10000 100000] [--dim 384]

Measures, on the local docker Postgres:
  1. ingest throughput through the public API (derive + put_embedding)
  2. search latency at several corpus sizes, against a raw pgvector query on the same rows
  3. the cost of policy filters
  4. HNSW (approximate) search: build time, latency, recall@k vs exact, and result counts under filters
  5. retraction cascade latency vs. number of descendants

Vectors are random unit vectors: this measures the storage layer, not retrieval quality.
"""

import argparse
import json
import platform
import time
import uuid

import numpy as np

from receiptdb import Ledger, Policy
from receiptdb.labels import LICENSE_RANKS, TRUST_LEVELS
from receiptdb.ledger import _vec, record_id

from .harness import recall_summary

MODEL = "bench@384"


def pct(xs: list[float], p: float) -> float:
    return float(np.percentile(xs, p))


def unit(rng: np.random.Generator, n: int, dim: int) -> np.ndarray:
    v = rng.standard_normal((n, dim)).astype(np.float32)
    return v / np.linalg.norm(v, axis=1, keepdims=True)


class Data:
    """Vector generator. "uniform" is HNSW's worst case; "clustered" approximates real embeddings
    (topics as a Gaussian mixture), and queries are drawn from the same distribution."""

    def __init__(self, kind: str, dim: int, rng: np.random.Generator, clusters: int = 1000, spread: float = 0.35):
        self.kind, self.dim, self.rng, self.spread = kind, dim, rng, spread
        self.centroids = unit(rng, clusters, dim) if kind == "clustered" else None

    def sample(self, n: int) -> np.ndarray:
        if self.kind == "uniform":
            return unit(self.rng, n, self.dim)
        idx = self.rng.integers(0, len(self.centroids), n)
        v = self.centroids[idx] + self.spread * unit(self.rng, n, self.dim)
        return (v / np.linalg.norm(v, axis=1, keepdims=True)).astype(np.float32)


def bench_ingest(led: Ledger, rng, dim: int, n_chunks: int = 2000) -> dict:
    vecs = unit(rng, n_chunks, dim)
    t = time.perf_counter()
    src = None
    for i in range(n_chunks):
        if i % 20 == 0:
            src = led.put_source(f"doc {i}", f"bench://ingest/{i // 20}", {"trust": "verified", "license": "internal"})
        chunk = led.derive("chunk", f"chunk {i} {uuid.uuid4()}", [src], "bench:split@1")
        led.put_embedding(chunk, vecs[i].tolist(), MODEL)
    dt = time.perf_counter() - t
    return {"chunks": n_chunks, "seconds": round(dt, 2), "chunks_per_s": round(n_chunks / dt, 1),
            "ms_per_chunk": round(1000 * dt / n_chunks, 2)}


def bench_ingest_batch(led: Ledger, rng, dim: int, n_chunks: int = 20000, batch: int = 1000, readers: int = 0) -> dict:
    """Ingest through derive_many: chunks and their embeddings, `batch` chunks per call. With `readers`, each
    batch's source is readable by one of that many groups (as `bulk_load`'s `groups`), so the writes reach the
    ACL index (`records_acl_principals_idx`, partial: public records never do; M5-33)."""
    vecs = unit(rng, n_chunks, dim)
    t = time.perf_counter()
    for start in range(0, n_chunks, batch):
        labels = {"trust": "verified", "license": "internal"}
        if readers:
            labels["readers"] = [f"group:g{(start // batch) % readers}"]
        src = led.put_source(f"batch doc {start} {uuid.uuid4()}", f"bench://batch/{start}", labels)
        items = []
        for i in range(start, min(start + batch, n_chunks)):
            text = f"batch chunk {i}"
            cid = record_id("chunk", text, [src], "bench:split@1", None)
            items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"})
            items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                          "embedding": vecs[i].tolist(), "embedding_model": MODEL})
        led.derive_many(items)
    dt = time.perf_counter() - t
    return {"chunks": n_chunks, "batch": batch, "readers": readers, "seconds": round(dt, 2),
            "chunks_per_s": round(n_chunks / dt, 1), "ms_per_chunk": round(1000 * dt / n_chunks, 3)}


def bulk_load(led: Ledger, data: Data, n_chunks: int, per_source: int = 20, groups: int = 0, flush: bool = True) -> None:
    """Load `n_chunks` chunks (+ one embedding each) with realistic labels, via COPY.

    Rows match what the API writes: 30% of sources are low trust, 20% are cc-by-nc. With `groups`, every
    record is readable by one of that many groups (source s by `group:g{s % groups}`), so a caller holding
    one group reads 1/groups of the corpus; without it everything is public.

    `flush` (the default) merges the ACL index's GIN pending list after the load (M5-33), as the product's batch
    writes do at their end (M5-43, migration 0027's `fastupdate = on`): this load writes by COPY, past the batch
    writer, so it merges here, and a restricted search is measured on the state a batch leaves whatever autovacuum
    did. `flush=False` leaves the state an unmerged load leaves (the `--no-flush` arm).
    """
    vecs = data.sample(n_chunks)
    n_sources = n_chunks // per_source
    with led.conn.transaction(), led.conn.cursor() as cur:
        vec_rows = []
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated,"
                      " pii, origins, embedding_model, acl) FROM STDIN") as copy:
            edges = []
            for s in range(n_sources):
                trust = "low" if s % 10 < 3 else "verified"
                license = "cc-by-nc" if s % 5 == 0 else "internal"
                tr, lic, rank = TRUST_LEVELS[trust], license, LICENSE_RANKS[license]
                acl = json.dumps([[f"group:g{s % groups}"]]) if groups else "[]"
                uri = f"bench://src/{s}"
                sid = f"s{s}"
                copy.write_row((sid, "source", f"source {s}", uri, "source", tr, lic, rank, False, False, [uri], None, acl))
                for c in range(per_source):
                    i = s * per_source + c
                    cid, eid = f"c{i}", f"e{i}"
                    copy.write_row((cid, "chunk", f"chunk {i}", None, "bench:split@1", tr, lic, rank, False, False,
                                    [uri], None, acl))
                    copy.write_row((eid, "embedding", "", None, f"embed:{MODEL}", tr, lic, rank, False, False,
                                    [uri], MODEL, acl))
                    vec_rows.append((eid, MODEL, _vec(vecs[i].tolist())))
                    edges += [(cid, sid), (eid, cid)]
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for e in edges:
                copy.write_row(e)
        with cur.copy("COPY vectors (id, model, embedding) FROM STDIN") as copy:
            for r in vec_rows:
                copy.write_row(r)
        cur.execute("INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (MODEL,))
    led.conn.execute("ANALYZE records")
    led.conn.execute("ANALYZE vectors")
    led.conn.execute("ANALYZE edges")
    if flush:
        led.conn.execute("SELECT gin_clean_pending_list('records_acl_principals_idx'::regclass)")


def bench_search(led: Ledger, data: Data, queries: int = 50, k: int = 10) -> dict:
    qs = data.sample(queries)
    raw_sql = "SELECT id FROM vectors WHERE model = %s ORDER BY embedding <=> %s::halfvec LIMIT %s"
    cases = {
        "raw pgvector (no ReceiptDB)": lambda q: led.conn.execute(raw_sql, (MODEL, _vec(q), k)).fetchall(),
        "ReceiptDB, default policy": lambda q: led.search_vector(q, MODEL, None, k),
        "ReceiptDB, commercial + min_trust=verified": lambda q: led.search_vector(
            q, MODEL, Policy(min_trust="verified", commercial_use=True), k),
    }
    out = {}
    for name, fn in cases.items():
        fn(qs[0].tolist())  # warm up
        lat = []
        for q in qs:
            t = time.perf_counter()
            fn(q.tolist())
            lat.append(1000 * (time.perf_counter() - t))
        out[name] = {"p50_ms": round(pct(lat, 50), 2), "p95_ms": round(pct(lat, 95), 2)}
    return out


def bench_ann(led: Ledger, data: Data, queries: int = 200, k: int = 10, ef_values=(40, 100, 400)) -> dict:
    """Build an HNSW index and compare ANN search to exact search on the same queries (200: enough for the
    three decimals recall is reported to, with a 95% confidence interval; issue hunt H-017)."""
    qs = [q.tolist() for q in data.sample(queries)]
    policies = {"default policy": None, "commercial + min_trust=verified": Policy(min_trust="verified", commercial_use=True)}
    exact = {name: [[h.record_id for h in led.search_vector(q, MODEL, pol, k)] for q in qs] for name, pol in policies.items()}
    t = time.perf_counter()
    led.create_ann_index(MODEL, data.dim)
    out = {"index_build_s": round(time.perf_counter() - t, 1)}
    for ef in ef_values:
        led.ann_ef_search = ef
        for name, pol in policies.items():
            led.search_vector(qs[0], MODEL, pol, k)  # warm up
            lat, recall, counts = [], [], []
            for q, truth in zip(qs, exact[name]):
                t = time.perf_counter()
                got = [h.record_id for h in led.search_vector(q, MODEL, pol, k)]
                lat.append(1000 * (time.perf_counter() - t))
                recall.append(len(set(got) & set(truth)) / len(truth))
                counts.append(len(got))
            out[f"ANN ef_search={ef}, {name}"] = {
                "p50_ms": round(pct(lat, 50), 2), "p95_ms": round(pct(lat, 95), 2),
                **recall_summary(recall, k), "min_results": min(counts)}
    led.ann_ef_search = 100
    return out


def bench_retract(led: Ledger, rng, dim: int) -> dict:
    out = {}
    for fanout in (10, 100, 1000):
        uri = f"bench://fanout/{fanout}"
        src = led.put_source(f"fanout {fanout} {uuid.uuid4()}", uri, {"trust": "verified", "license": "internal"})
        vecs = unit(rng, fanout, dim)
        chunks = []
        for i in range(fanout):
            c = led.derive("chunk", f"fan {fanout} {i} {uuid.uuid4()}", [src], "bench:split@1")
            led.put_embedding(c, vecs[i].tolist(), MODEL)
            chunks.append(c)
        for j in range(0, fanout, 10):  # one answer per 10 chunks
            led.record_answer(f"q{j}", "a", chunks[j:j + 10], "bench:agent@1")
        t = time.perf_counter()
        dry = led.retract(uri, "bench", dry_run=True)
        dry_ms = 1000 * (time.perf_counter() - t)
        t = time.perf_counter()
        real = led.retract(uri, "bench")
        real_ms = 1000 * (time.perf_counter() - t)
        out[f"{real.count} descendants"] = {"dry_run_ms": round(dry_ms, 1), "retract_ms": round(real_ms, 1),
                                                   "by_kind": dict(dry.by_kind)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[10_000, 100_000])
    ap.add_argument("--dim", type=int, default=384)
    ap.add_argument("--data", choices=["clustered", "uniform"], default="clustered")
    ap.add_argument("--readers", type=int, default=100,
                    help="groups the restricted batch ingest's sources are readable by, one each (M5-33)")
    args = ap.parse_args()
    rng = np.random.default_rng(0)

    led = Ledger.connect(schema="receipt_bench")
    led.init_schema(reset=True)
    env = {
        "machine": f"{platform.machine()} {platform.system()}",
        "postgres": led.conn.execute("SHOW server_version").fetchone()["server_version"],
        "pgvector": led.conn.execute("SELECT extversion FROM pg_extension WHERE extname='vector'").fetchone()["extversion"],
        "shared_buffers": led.conn.execute("SHOW shared_buffers").fetchone()["shared_buffers"],
        "dim": args.dim,
        "data": args.data,
    }
    data = Data(args.data, args.dim, rng)
    results = {"env": env, "ingest": bench_ingest(led, rng, args.dim),
               "ingest_batch": bench_ingest_batch(led, rng, args.dim),
               "ingest_batch_restricted": bench_ingest_batch(led, rng, args.dim, readers=args.readers)}
    print(json.dumps({k: results[k] for k in ("env", "ingest", "ingest_batch", "ingest_batch_restricted")}, indent=2))

    results["search"] = {}
    for n in args.sizes:
        led.init_schema(reset=True)
        t = time.perf_counter()
        bulk_load(led, data, n)
        load_s = time.perf_counter() - t
        results["search"][n] = {"bulk_load_s": round(load_s, 1), **bench_search(led, data), **bench_ann(led, data)}
        print(json.dumps({f"search @ {n:,} chunks": results["search"][n]}, indent=2))

    results["retract"] = bench_retract(led, rng, args.dim)
    print(json.dumps({"retract (on the largest corpus)": results["retract"]}, indent=2))
    with open(f"bench/results-{args.data}.json", "w") as f:
        json.dump(results, f, indent=2, default=str)
    led.close()


if __name__ == "__main__":
    main()
