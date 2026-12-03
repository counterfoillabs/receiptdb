"""Vector memory (roadmap M2-20, perf lever P10; recall at half precision, M5-20): what 16-bit HNSW indexes
save, and what they cost in recall, told apart from the variance of the HNSW build itself.

    python -m bench.vector_memory [--chunks 200000] [--corpora clustered squad] [--ef-search 40,100,400]
                                  [--builds 1] [--binary] [--uniform-chunks 200000] [--queries 200] [--k 10]
                                  [--out bench/results-vector-memory.json]

For each corpus, the vectors go into a plain table (one model, as ReceiptDB's per-model partial index sees
them) and each index variant is built in turn, with the HNSW parameters ReceiptDB would choose for that size:

  vector                 the full-precision index (the baseline)
  halfvec                an index over embedding::halfvec (16-bit floats), as ReceiptDB stores vectors since 0.5
  halfvec, re-ranked 2k  the same index, 2k candidates re-ranked by the full-precision distance
  binary xR, re-ranked   (--binary) an index over binary_quantize(embedding) (1 bit per dimension, Hamming
                         distance); k*R candidates re-ranked at full precision. 0.72 at best (M2-20), so not
                         in the default run

Each index is searched at every `--ef-search` breadth and built `--builds` times, each build on a new
connection: pgvector draws each node's level from the backend's random state, so every build is a different
graph. Each build reports its size, build time, p50/p95 latency and recall@k against the exact top-k (numpy,
float64, cosine) with the 95% interval of its queries; the spread across builds (mean, minimum, maximum) is
reported separately, so one build's luck isn't read as the index type's. "exact halfvec" is the exact top-k
over the 16-bit-rounded vectors and queries: what an exact search over the rounded values finds (it bounds a
search over rounded values, not a graph built from rounded distances). The build gets `maintenance_work_mem`
above the 32-bit index's size, so both types build in memory; any NOTICE a build raises (pgvector's "graph no
longer fits") is kept in the JSON, and a build short of shared memory (a container's small /dev/shm) is
retried without parallel workers, as `receipt index build` does, and says so ("serial retry": the error and the
failed attempt's seconds; `build_s` times the build that succeeded).

Memory: the exact top-k is computed from a float64 copy of the corpus, twice (32-bit and rounded): about 3 GB each
at 1M vectors of 384 dimensions, so a laptop run at 1M needs that free beside PostgreSQL.

Corpora: "clustered" synthetic vectors (bench.bench.Data, 384 dims, a Gaussian mixture around 1,000
centroids), "squad", real SQuAD passages embedded with bge-small (bench.real_embeddings; its questions as
queries), and "uniform" (only when named): uniform unit vectors in 384 dimensions are nearly equidistant, so the
true top-k is barely separated from the rest and every graph search collapses whatever the precision; it shows
HNSW's worst case, not a cost of `halfvec`. Writes `--out` (JSON) and prints a table, the interval in every cell.
"""

import argparse
import json
import time
from contextlib import closing

import numpy as np
import psycopg
from psycopg import sql

from receiptdb import Ledger
from receiptdb.ledger import _ann_pick, _short_of_shared_memory, _vec

from .bench import Data, pct
from .harness import recall_summary

SCHEMA = "receipt_bench_vecmem"


def params_for(n: int) -> tuple[int, int, int]:
    """(m, ef_construction, ef_search) as Ledger.create_ann_index chooses them for `n` vectors."""
    return _ann_pick(n)


def build_memory_mb(n: int, dim: int, m: int) -> int:
    """maintenance_work_mem for an in-memory HNSW build of the 32-bit index (Ledger._build_memory's estimate
    with 4-byte values): the larger of the two types, so neither build spills."""
    return int(n * (4 * dim + 16 * m + 100) * 1.2 / 2**20) + 64


def corpus(name: str, n: int, queries: int, rng) -> tuple[np.ndarray, np.ndarray]:
    if name == "squad":
        from .real_embeddings import CachedEmbedder, load_squad
        passages, _, questions = load_squad(19_000, queries)
        emb = CachedEmbedder()
        vecs = np.array(emb.embed_many(passages), dtype=np.float32)
        qs = np.array([emb.embed_query(q) for q in questions], dtype=np.float32)
    else:
        data = Data(name, 384, rng)
        vecs, qs = data.sample(n), data.sample(queries)
    norm = lambda a: a / np.linalg.norm(a, axis=1, keepdims=True)  # noqa: E731 (cosine: compare unit vectors)
    return norm(vecs).astype(np.float32), norm(qs).astype(np.float32)


def exact_top(vecs: np.ndarray, qs: np.ndarray, k: int) -> list[list[int]]:
    """The exact top-k by cosine similarity, computed in float64 whatever the inputs' precision."""
    v = vecs.astype(np.float64)
    v = v / np.linalg.norm(v, axis=1, keepdims=True)
    out = []
    for q in qs.astype(np.float64):
        sims = v @ (q / np.linalg.norm(q))
        out.append([int(i) for i in np.argsort(-sims, kind="stable")[:k]])
    return out


def halfvec_ceiling(vecs: np.ndarray, qs: np.ndarray, truth: list[list[int]], k: int) -> dict:
    """Recall@k of the exact search over the 16-bit-rounded vectors and queries (np.float16, as halfvec stores
    them; the distances in float64) against `truth`, the 32-bit exact top-k: the most an exact search over the
    rounded values finds."""
    rounded = exact_top(vecs.astype(np.float16), qs.astype(np.float16), k)
    return recall_summary([len(set(r) & set(t)) / k for r, t in zip(rounded, truth)], k)


def spread(values: list[float]) -> dict:
    return {"mean": round(float(np.mean(values)), 3), "min": round(min(values), 3), "max": round(max(values), 3)}


def evaluate(name: str, vecs: np.ndarray, qs: np.ndarray, k: int, breadths: list[int], builds: int,
             binary: bool = False) -> dict:
    (n, dim) = vecs.shape
    m, efc, default_ef = params_for(n)
    memory = build_memory_mb(n, dim, m)
    t, d = sql.Identifier(SCHEMA, "v"), sql.Literal(dim)
    with closing(Ledger.connect(schema=SCHEMA)) as led:
        conn = led.conn
        conn.execute(sql.SQL("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id int PRIMARY KEY, embedding vector({d}) NOT NULL)")
                     .format(t=t, d=d))
        with conn.transaction(), conn.cursor() as cur:
            with cur.copy(sql.SQL("COPY {} (id, embedding) FROM STDIN").format(t)) as copy:
                for i, v in enumerate(vecs):
                    copy.write_row((i, _vec(v.tolist())))
        conn.execute(sql.SQL("ANALYZE {}").format(t))
        stored = {r["kind"]: round(float(r["b"])) for r in conn.execute(sql.SQL(
            "SELECT 'vector' AS kind, avg(pg_column_size(embedding)) AS b FROM {t} UNION ALL "
            "SELECT 'halfvec', avg(pg_column_size(embedding::halfvec)) FROM {t} UNION ALL "
            "SELECT 'bit', avg(pg_column_size(binary_quantize(embedding))) FROM {t}").format(t=t))}
    truth = exact_top(vecs, qs, k)
    out: dict = {"vectors": n, "dim": dim, "m": m, "ef_construction": efc, "ef_search": breadths,
                 "ef_search ReceiptDB picks": default_ef, "builds": builds, "maintenance_work_mem": f"{memory}MB",
                 "exact halfvec": halfvec_ceiling(vecs, qs, truth, k), "bytes per stored vector": stored,
                 "variants": {}}
    print(json.dumps({name: {"exact halfvec": out["exact halfvec"]}}), flush=True)
    q_vec = sql.SQL("%(q)s::vector({})").format(d)
    indexes = {  # index -> its expression and opclass
        "vector": sql.SQL("embedding vector_cosine_ops"),
        "halfvec": sql.SQL("(embedding::halfvec({d})) halfvec_cosine_ops").format(d=d),
        "binary": sql.SQL("(binary_quantize(embedding)::bit({d})) bit_hamming_ops").format(d=d),
    }
    queries = {  # label -> (index, candidates as a multiple of k, query)
        "vector": ("vector", 1, sql.SQL("SELECT id FROM {t} ORDER BY embedding <=> {q} LIMIT %(k)s").format(t=t, q=q_vec)),
        "halfvec": ("halfvec", 1, sql.SQL("SELECT id FROM {t} ORDER BY embedding::halfvec({d}) <=> %(q)s::halfvec({d}) "
                                          "LIMIT %(k)s").format(t=t, d=d)),
        "halfvec, re-ranked 2k": ("halfvec", 2, sql.SQL(
            "SELECT id FROM (SELECT id, embedding FROM {t} ORDER BY embedding::halfvec({d}) <=> %(q)s::halfvec({d}) "
            "LIMIT %(cand)s) c ORDER BY embedding <=> {q} LIMIT %(k)s").format(t=t, d=d, q=q_vec)),
    }
    if binary:
        for mult in (4, 10, 40):
            queries[f"binary x{mult}, re-ranked"] = ("binary", mult, sql.SQL(
                "SELECT id FROM (SELECT id, embedding FROM {t} ORDER BY binary_quantize(embedding)::bit({d}) <~> "
                "binary_quantize({q}) LIMIT %(cand)s) c ORDER BY embedding <=> {q} LIMIT %(k)s").format(t=t, d=d, q=q_vec))
    for label in queries:
        out["variants"][label] = {"builds": []}
    for index in dict.fromkeys(ix for ix, _, _ in queries.values()):
        for b in range(builds):
            # A new connection, so a new backend and a new random state: a different graph each build.
            with closing(Ledger.connect(schema=SCHEMA)) as led:
                conn, notices = led.conn, []
                conn.add_notice_handler(lambda diag, notices=notices: notices.append(diag.message_primary))
                conn.execute(sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(SCHEMA, "v_ann")))
                serial = None  # as Ledger.create_ann_index: short of shared memory, the build retries serially
                for workers in (None, 0):
                    notices.clear()  # the build's own, not the DROP's or a failed attempt's
                    started = time.perf_counter()
                    try:
                        with conn.transaction():
                            conn.execute("SET LOCAL statement_timeout = 0")
                            conn.execute(sql.SQL("SET LOCAL maintenance_work_mem = {}").format(sql.Literal(f"{memory}MB")))
                            if workers is not None:
                                conn.execute("SET LOCAL max_parallel_maintenance_workers = 0")
                            conn.execute(sql.SQL("CREATE INDEX v_ann ON {t} USING hnsw ({e}) WITH (m = {m}, "
                                                 "ef_construction = {efc})")
                                         .format(t=t, e=indexes[index], m=sql.Literal(m), efc=sql.Literal(efc)))
                        break
                    except psycopg.Error as e:
                        if workers is None and _short_of_shared_memory(e):
                            serial = {"error": str(e).strip(), "failed_attempt_s": round(time.perf_counter() - started, 1)}
                            continue
                        raise
                build_s = round(time.perf_counter() - started, 1)
                size = conn.execute("SELECT pg_relation_size(%s::regclass) AS b", (f"{SCHEMA}.v_ann",)).fetchone()["b"]
                for label, (ix, mult, query) in queries.items():
                    if ix != index:
                        continue
                    cand, cells = k * mult, {}
                    for ef in breadths:
                        breadth = max(ef, cand)  # fetching `cand` candidates needs a breadth of at least that
                        lat, recall = [], []
                        for j, q in enumerate(qs):
                            with conn.transaction(force_rollback=True):
                                conn.execute("SELECT set_config('hnsw.ef_search', %s, true)", (str(breadth),))
                                started = time.perf_counter()
                                got = [r["id"] for r in conn.execute(query, {"q": _vec(q.tolist()), "k": k, "cand": cand})]
                                lat.append(1000 * (time.perf_counter() - started))
                            recall.append(len(set(got) & set(truth[j])) / k)
                        cells[str(ef)] = {"ef_search": breadth, "p50_ms": round(pct(lat[1:], 50), 2),
                                          "p95_ms": round(pct(lat[1:], 95), 2), **recall_summary(recall, k)}
                    entry = {"build": b + 1, "index_MB": round(size / 1e6, 1), "index_bytes_per_vector": round(size / n),
                             "build_s": build_s, "notices": list(notices), "serial retry": serial, "by ef_search": cells}
                    out["variants"][label]["builds"].append(entry)
                    print(json.dumps({name: {label: entry}}), flush=True)
    for v in out["variants"].values():  # the build spread, apart from each build's query interval
        v["build spread"] = {ef: spread([b["by ef_search"][ef][f"recall@{k}"] for b in v["builds"]])
                             for ef in map(str, breadths)}
    return out


def table(results: dict) -> str:
    """Recall per variant and breadth: each build's figure with its 95% interval and, with more than one
    build, the mean and range across builds."""
    k, lines = results["k"], []
    for name, c in results["corpora"].items():
        ceiling = c["exact halfvec"]
        lines += [f"\n{name}: {c['vectors']:,} vectors, m {c['m']}, ef_construction {c['ef_construction']}, "
                  f"{c['builds']} build(s); exact halfvec {ceiling[f'recall@{k}']:.3f} ±{ceiling['ci95']:.3f}",
                  "| variant | " + " | ".join(f"ef {ef}" for ef in c["ef_search"]) + " |",
                  "|---|" + "---|" * len(c["ef_search"])]
        for label, v in c["variants"].items():
            cells = []
            for ef in map(str, c["ef_search"]):
                per = [b["by ef_search"][ef] for b in v["builds"]]
                cell = " / ".join(f"{p[f'recall@{k}']:.3f} ±{p['ci95']:.3f}" for p in per)
                if len(per) > 1:
                    s = v["build spread"][ef]
                    cell += f" (builds: mean {s['mean']:.3f}, {s['min']:.3f}–{s['max']:.3f})"
                cells.append(cell)
            lines.append(f"| {label} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunks", type=int, default=200_000, help="vectors in the clustered corpus")
    ap.add_argument("--uniform-chunks", type=int, default=200_000,
                    help="vectors in the uniform corpus (HNSW's worst case; larger adds build time, not insight)")
    ap.add_argument("--corpora", nargs="+", default=["clustered", "squad"], choices=["clustered", "uniform", "squad"])
    ap.add_argument("--ef-search", default="40,100,400", help="breadths each index is searched at, comma-separated")
    ap.add_argument("--builds", type=int, default=1, help="builds of each index (a new connection and graph each)")
    ap.add_argument("--binary", action="store_true", help="also the binary-quantised variants (M2-20)")
    ap.add_argument("--queries", type=int, default=200)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--out", default="bench/results-vector-memory.json")
    args = ap.parse_args()
    try:
        breadths = [int(x) for x in args.ef_search.split(",") if x.strip()]
    except ValueError:
        breadths = []
    if not breadths or min(breadths) < 1 or args.builds < 1:
        ap.error("--ef-search needs positive whole breadths, comma-separated, and --builds at least 1")
    rng = np.random.default_rng(0)
    with closing(Ledger.connect(schema=SCHEMA)) as led:
        led.conn.execute("CREATE EXTENSION IF NOT EXISTS vector")  # a fresh database: nothing has created it yet
        led.conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        versions = led.conn.execute("SELECT version() AS pg, extversion AS pgvector FROM pg_extension "
                                    "WHERE extname = 'vector'").fetchone()
        parallel = led.conn.execute("SELECT current_setting('max_parallel_maintenance_workers') AS w").fetchone()["w"]
    results = {"k": args.k, "queries": args.queries, "versions": versions,
               "build settings": {"max_parallel_maintenance_workers": parallel,
                                  "maintenance_work_mem": "per corpus, above the 32-bit index's size"},
               "corpora": {}}
    try:
        for name in args.corpora:
            vecs, qs = corpus(name, args.uniform_chunks if name == "uniform" else args.chunks, args.queries, rng)
            results["corpora"][name] = evaluate(name, vecs, qs, args.k, breadths, args.builds, args.binary)
    finally:
        with closing(Ledger.connect(schema=SCHEMA)) as led:
            led.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(SCHEMA)))
    with open(args.out, "w") as f:
        json.dump(results, f, indent=2, default=str)
    print(table(results))


if __name__ == "__main__":
    main()
