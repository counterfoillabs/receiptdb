"""Scale and concurrency benchmark. Usage: python -m bench.scale [--chunks 1000000] [--seconds 30] [--m 24 --ef-construction 128]
                                [--ef-search 100,200,400] [--builds 1]

1. Bulk-load N clustered chunks, build an HNSW index, measure ANN latency and recall@10 vs exact
   (200 queries, with a confidence interval; --queries). With --builds N the index is built N times on the same
   corpus (a new connection and graph each), its breadths searched in a rotated order each build after an untimed warm pass; every row carries a
   fingerprint of the IDs it returned and each build its index's OID and size, so two identical rows are told from a
   copy (M5-40). `ann_filtered`, `index` and `index_build_s` stay the first build's, as before; `builds` has each
   build and `build_spread` the mean and range across them.
2. Mixed workload for T seconds on that corpus: W writer threads (derive_many batches of chunks +
   embeddings), R reader threads (policy-filtered ANN search), and one admin thread retracting
   sources that writers are deriving from. Then verify every batch either fully landed or was
   refused, and that nothing deadlocked.
"""

import argparse
import hashlib
import json
import statistics
import threading
import time
import uuid

import numpy as np
from psycopg import sql

from receiptdb import Ledger, Policy, TaintedInputError, record_id

from .bench import MODEL, Data, bulk_load, pct
from .harness import recall_summary

SCHEMA = "receipt_bench_scale"


def exact_truth(led, qs, pol, k=10):
    """The exact top `k` under the filter for each query: the ANN index's setting hidden for the scan, so
    search_vector does an exact search (it doesn't depend on the index, so one truth serves every build)."""
    dim = led.conn.execute("SELECT value FROM settings WHERE key = %s", (f"ann_dim:{MODEL}",)).fetchone()
    led.conn.execute("DELETE FROM settings WHERE key = %s", (f"ann_dim:{MODEL}",))
    try:
        return [[h.record_id for h in led.search_vector(q, MODEL, pol, k)] for q in qs]
    finally:
        led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s)", (f"ann_dim:{MODEL}", dim["value"]))


def fingerprint(id_lists) -> str:
    """A short digest of the ID lists a row's queries returned, in order: two rows with the same figures and
    different fingerprints are two measurements, the same fingerprint the same results (M5-40)."""
    h = hashlib.sha256()
    for ids in id_lists:
        h.update(",".join(map(str, ids)).encode())
        h.update(b"\n")
    return h.hexdigest()[:12]


def ef_order(ef_values, build: int) -> list:
    """The breadths in build `build`'s order (1-based): the list rotated by one more each build, so no breadth is
    always the first searched on a just-built index (M5-40)."""
    ef_values = list(ef_values)
    r = (build - 1) % len(ef_values)
    return ef_values[r:] + ef_values[:r]


def ann_rows(led, qs, exact, pol, ef_values, k=10) -> dict:
    """ANN latency, recall@k against `exact` and the fingerprint at each breadth, searched in the order given;
    the rows keyed in that order."""
    out = {}
    for ef in ef_values:
        led.ann_ef_search = ef
        lat, rec, got_all = [], [], []
        for q, truth in zip(qs, exact):
            t = time.perf_counter()
            got = [h.record_id for h in led.search_vector(q, MODEL, pol, k)]
            lat.append(1000 * (time.perf_counter() - t))
            rec.append(len(set(got) & set(truth)) / k)
            got_all.append(got)
        out[f"ef_search={ef}"] = {"p50_ms": round(pct(lat, 50), 2), "p95_ms": round(pct(lat, 95), 2),
                                  **recall_summary(rec, k), "fingerprint": fingerprint(got_all)}
    led.ann_ef_search = 100
    return out


def ann_quality(led, data, queries=200, k=10, ef_values=(100, 200, 400)):
    """ANN latency and recall@k under the filter against exact search on `queries` queries. 200 by default:
    the 30 the first runs used put more sampling noise in the mean than the differences read from it
    (issue hunt H-017), so the result carries a 95% confidence interval too."""
    qs = [q.tolist() for q in data.sample(queries)]
    pol = Policy(min_trust="verified", commercial_use=True)
    return ann_rows(led, qs, exact_truth(led, qs, pol, k), pol, ef_values, k)


def index_identity(led) -> dict:
    """The HNSW index's OID and size, so a build is told from the one before it."""
    row = led.conn.execute(
        "SELECT c.oid::bigint AS oid, pg_relation_size(c.oid) AS bytes FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam "
        "WHERE i.indrelid = %s::regclass AND a.amname = 'hnsw' ORDER BY c.oid DESC LIMIT 1", (f"{SCHEMA}.vectors",)).fetchone()
    return {"index_oid": row["oid"], "index_bytes": row["bytes"]} if row else {}


def drop_index(led) -> None:
    """The HNSW index on the bench's vectors, dropped so the next build starts as the first did."""
    for r in led.conn.execute(
            "SELECT c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_am a ON a.oid = c.relam WHERE i.indrelid = %s::regclass AND a.amname = 'hnsw'",
            (f"{SCHEMA}.vectors",)).fetchall():
        led.conn.execute(sql.SQL("DROP INDEX {}").format(sql.Identifier(SCHEMA, r["name"])))


def spread(values) -> dict:
    return {"mean": round(statistics.fmean(values), 3), "min": round(min(values), 3), "max": round(max(values), 3)}


def build_spread(builds, ef_values) -> dict:
    """Across builds: the build time's mean and range, and per breadth recall@10 and p50's and how many distinct
    result sets."""
    out = {}
    if all("index_build_s" in b for b in builds):
        out["index_build_s"] = spread([b["index_build_s"] for b in builds])
    for ef in ef_values:
        rows = [b["ann_filtered"][f"ef_search={ef}"] for b in builds]
        out[f"ef_search={ef}"] = {"recall@10": spread([r["recall@10"] for r in rows]),
                                  "p50_ms": spread([r["p50_ms"] for r in rows]),
                                  "distinct_fingerprints": len({r["fingerprint"] for r in rows})}
    return out


def mixed_workload(data, seconds, writers, readers, batch=200, sources_n=2000, retract_every=1.0):
    stop = time.monotonic() + seconds
    stats = {"batches_ok": 0, "batches_refused": 0, "chunks_written": 0, "write_s": [], "read_ms": [],
             "retracts": 0, "errors": [], "expected_ids": set()}
    lock = threading.Lock()
    admin_led = Ledger.connect(schema=SCHEMA)
    run = uuid.uuid4().hex[:8]
    sources = [admin_led.put_source(f"live source {i} {run}", f"bench://live/{run}/{i}",
                                    {"trust": "verified", "license": "internal"}) for i in range(sources_n)]

    def writer(wid):
        led = Ledger.connect(schema=SCHEMA)
        rng = np.random.default_rng(wid)
        n = 0
        while time.monotonic() < stop:
            src = sources[int(rng.integers(0, len(sources)))]
            vecs = data.sample(batch)
            items, ids = [], []
            for i in range(batch):
                text = f"w{wid} b{n} c{i} {uuid.uuid4()}"
                cid = record_id("chunk", text, [src], "bench:split@1", None)
                items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"})
                items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                              "embedding": vecs[i].tolist(), "embedding_model": MODEL})
                ids.append(cid)
            t = time.perf_counter()
            try:
                led.derive_many(items)
                with lock:
                    stats["batches_ok"] += 1
                    stats["chunks_written"] += batch
                    stats["write_s"].append(time.perf_counter() - t)
                    stats["expected_ids"].update(ids)
            except TaintedInputError:  # the admin thread retracted this source first: refused as a whole
                with lock:
                    stats["batches_refused"] += 1
            except Exception as e:
                with lock:
                    stats["errors"].append(f"writer {wid}: {type(e).__name__}: {e}")
            n += 1
        led.close()

    def reader(rid):
        led = Ledger.connect(schema=SCHEMA)
        pol = Policy(min_trust="verified", commercial_use=True)
        while time.monotonic() < stop:
            q = data.sample(1)[0].tolist()
            t = time.perf_counter()
            try:
                led.search_vector(q, MODEL, pol, 10)
                with lock:
                    stats["read_ms"].append(1000 * (time.perf_counter() - t))
            except Exception as e:
                with lock:
                    stats["errors"].append(f"reader {rid}: {type(e).__name__}: {e}")
        led.close()

    def admin():
        i = 0
        while time.monotonic() < stop:
            time.sleep(retract_every)
            try:
                admin_led.retract(f"bench://live/{run}/{i}", "retracted during load")
                stats["retracts"] += 1
            except Exception as e:
                stats["errors"].append(f"admin: {type(e).__name__}: {e}")
            i += 1

    threads = ([threading.Thread(target=writer, args=(w,)) for w in range(writers)]
               + [threading.Thread(target=reader, args=(r,)) for r in range(readers)] + [threading.Thread(target=admin)])
    t0 = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=seconds + 120)
    elapsed = time.perf_counter() - t0
    hung = [th.name for th in threads if th.is_alive()]
    landed = admin_led.conn.execute("SELECT count(*) AS n FROM records WHERE id = ANY(%s)",
                                    (list(stats["expected_ids"]),)).fetchone()["n"]
    # Every committed batch must be fully present, and no partial batch may exist.
    partial = admin_led.conn.execute(
        """SELECT count(*) AS n FROM records c WHERE c.kind = 'chunk' AND c.transform = 'bench:split@1'
           AND c.payload LIKE 'w%%' AND NOT EXISTS (SELECT 1 FROM edges e JOIN records v ON v.id = e.child
                                                    WHERE e.parent = c.id AND v.kind = 'embedding')""").fetchone()["n"]
    admin_led.close()
    return {
        "seconds": round(elapsed, 1), "writers": writers, "readers": readers, "sources": sources_n,
        "chunks_written": stats["chunks_written"], "chunks_per_s": round(stats["chunks_written"] / elapsed, 1),
        "batches_ok": stats["batches_ok"], "batches_refused_after_retraction": stats["batches_refused"],
        "batch_p50_s": round(pct(stats["write_s"], 50), 3) if stats["write_s"] else None,
        "search_p50_ms": round(pct(stats["read_ms"], 50), 2) if stats["read_ms"] else None,  # none in a short run
        "search_p95_ms": round(pct(stats["read_ms"], 95), 2) if stats["read_ms"] else None,
        "searches": len(stats["read_ms"]), "retractions": stats["retracts"],
        "all_committed_chunks_present": landed == len(stats["expected_ids"]),
        "chunks_without_embedding": partial, "errors": stats["errors"][:5], "hung_threads": hung,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunks", type=int, default=1_000_000)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--readers", type=int, default=4)
    ap.add_argument("--maintenance-work-mem", default="2GB")
    ap.add_argument("--reuse", action="store_true", help="reuse the corpus and index from a previous run")
    ap.add_argument("--m", type=int, default=None, help="HNSW m (default: ReceiptDB picks from the corpus size)")
    ap.add_argument("--ef-construction", type=int, default=None, help="HNSW ef_construction (default: picked likewise)")
    ap.add_argument("--queries", type=int, default=200, help="queries for recall and latency under the filter")
    ap.add_argument("--out", default="bench/results-scale.json")
    ap.add_argument("--ef-search", default="100,200,400", help="breadths each build is searched at, comma-separated")
    ap.add_argument("--builds", type=int, default=1, help="builds of the index on the one corpus (not with --reuse)")
    args = ap.parse_args()
    try:
        breadths = [int(x) for x in args.ef_search.split(",") if x.strip()]
    except ValueError:
        breadths = []
    if not breadths or min(breadths) < 1 or args.builds < 1:
        ap.error("--ef-search needs positive whole breadths, comma-separated, and --builds at least 1")
    if args.reuse and args.builds > 1:
        ap.error("--builds needs a build: not with --reuse")
    data = Data("clustered", 384, np.random.default_rng(0))
    led = Ledger.connect(schema=SCHEMA)
    out = {"chunks": args.chunks}
    if not args.reuse:
        led.init_schema(reset=True)
        t = time.perf_counter()
        bulk_load(led, data, args.chunks)
        out["bulk_load_s"] = round(time.perf_counter() - t, 1)
    qs = [q.tolist() for q in data.sample(args.queries)]
    pol = Policy(min_trust="verified", commercial_use=True)
    builds, exact = [], None
    for b in range(1, (1 if args.reuse else args.builds) + 1):
        if not args.reuse:
            if b > 1:  # the last build dropped and a new connection (a new backend, its own random state), so
                drop_index(led)  # each build is the first's: the same statement on the same table, a different graph
                led.close()
                led = Ledger.connect(schema=SCHEMA)
            t = time.perf_counter()
            # The settings actually used: without --m, ReceiptDB picks them from the corpus size
            # (m=24, ef_construction=256 at 500k+).
            index = led.create_ann_index(MODEL, 384, m=args.m, ef_construction=args.ef_construction,
                                         maintenance_work_mem=args.maintenance_work_mem, parallel_workers=4)
            build_s = round(time.perf_counter() - t, 1)
        if exact is None:
            exact = exact_truth(led, qs, pol)
        order = ef_order(breadths, b)
        ann_rows(led, qs, exact, pol, order)  # untimed warm pass: the timed rows read a warm index, so the
        rows = ann_rows(led, qs, exact, pol, order)  # spread across builds is the graph's, not the cache's
        entry = {"build": b, **({"index": index, "index_build_s": build_s} if not args.reuse else {}),
                 **index_identity(led), "ef_order": order,
                 "ann_filtered": {f"ef_search={ef}": rows[f"ef_search={ef}"] for ef in breadths}}
        builds.append(entry)
        print(json.dumps({"build": entry}), flush=True)
    first = builds[0]
    if not args.reuse:
        out["index"], out["index_build_s"] = first["index"], first["index_build_s"]
    out["table_sizes"] = {r["t"]: r["size"] for r in led.conn.execute(
        "SELECT relname AS t, pg_size_pretty(pg_total_relation_size(c.oid)) AS size FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND relname IN ('records', 'vectors', 'edges')",
        (SCHEMA,))}
    out["ann_filtered"] = first["ann_filtered"]
    out["builds"] = builds
    if len(builds) > 1:
        out["build_spread"] = build_spread(builds, breadths)
    led.close()
    print(json.dumps(out, indent=2), flush=True)
    out["mixed_workload"] = mixed_workload(data, args.seconds, args.writers, args.readers)
    print(json.dumps({"mixed_workload": out["mixed_workload"]}, indent=2), flush=True)
    path = args.out
    try:
        previous = json.load(open(path)) if args.reuse else {}
    except FileNotFoundError:
        previous = {}
    with open(path, "w") as f:
        json.dump({**previous, **out}, f, indent=2)


if __name__ == "__main__":
    main()
