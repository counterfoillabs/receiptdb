"""Search for a caller who can read little, with and without the HNSW index (issue hunt FB2-1 and H-002).
    python -m bench.restricted [--sizes 25000 100000 200000] [--groups 100] [--queries 30]
Loads a clustered corpus where every record is readable by one of `groups` groups, so a caller holding one
group reads 1/groups of it (fewer than SELECTIVE_ROWS embeddings: the filter-first path). At each size it
times, without an index, exact search for a caller who reads everything and the restricted caller's search;
then builds the index and times both again. Before M1-24 the restricted caller without an index took
3-4x exact search (1.24 s at 200k, laptop). Writes bench/results-restricted.json."""

import argparse
import json
import time

import numpy as np

from receiptdb import Ledger, Policy

from .bench import MODEL, Data, bulk_load, pct

OUT = "bench/results-restricted.json"


def timed(fn, qs: list[list[float]]) -> dict:
    fn(qs[0])  # warm up (and the selectivity cache)
    lat, counts = [], []
    for q in qs:
        t = time.perf_counter()
        counts.append(len(fn(q)))
        lat.append(1000 * (time.perf_counter() - t))
    return {"p50_ms": round(pct(lat, 50), 2), "p95_ms": round(pct(lat, 95), 2), "min_results": min(counts)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[25_000, 100_000, 200_000])
    ap.add_argument("--groups", type=int, default=100)
    ap.add_argument("--queries", type=int, default=30)
    ap.add_argument("--k", type=int, default=10)
    ap.add_argument("--no-flush", action="store_true",
                    help="leave the ACL index's pending list as the load left it (M5-33's measurement)")
    args = ap.parse_args()
    rng = np.random.default_rng(0)
    data = Data("clustered", 384, rng)
    everyone = Policy(principals=tuple(f"group:g{g}" for g in range(args.groups)))
    one_group = Policy(principals=("group:g7",))
    led = Ledger.connect(schema="receipt_bench_restricted")
    results: dict = {"groups": args.groups, "k": args.k, "sizes": {}}
    for n in args.sizes:
        led.init_schema(reset=True)
        t = time.perf_counter()
        bulk_load(led, data, n, groups=args.groups, flush=not args.no_flush)
        led.conn.execute("ANALYZE records; ANALYZE vectors; ANALYZE edges")
        qs = [q.tolist() for q in data.sample(args.queries)]
        out = {"bulk_load_s": round(time.perf_counter() - t, 1), "readable_by_one_group": n // args.groups}
        out["exact search, reads everything"] = timed(lambda q: led.search_vector(q, MODEL, everyone, args.k), qs)
        out["no index, reads 1 group"] = timed(lambda q: led.search_vector(q, MODEL, one_group, args.k), qs)
        t = time.perf_counter()
        led.create_ann_index(MODEL, data.dim, concurrently=False)
        out["index_build_s"] = round(time.perf_counter() - t, 1)
        out["HNSW, reads everything"] = timed(lambda q: led.search_vector(q, MODEL, everyone, args.k), qs)
        out["HNSW present, reads 1 group"] = timed(lambda q: led.search_vector(q, MODEL, one_group, args.k), qs)
        results["sizes"][n] = out
        print(json.dumps({f"{n:,} chunks": out}, indent=2), flush=True)
    with open(OUT, "w") as f:
        json.dump(results, f, indent=2)
    led.close()


if __name__ == "__main__":
    main()
