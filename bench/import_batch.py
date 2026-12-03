"""Import throughput (roadmap M4-08): new and unchanged points a second through `import_points`, and sources a second
through `put_source` one at a time against `put_sources` in batches.

    python -m bench.import_batch --points 20000 --dim 384 [--out bench/results/<run>/import_batch.json]

It needs only the database (`RECEIPTDB_DSN`): the points come from an in-memory reader, so the store's own speed isn't
measured. Run it against an older checkout to compare (`PYTHONPATH=<checkout> python bench/import_batch.py`): the
`put_sources` leg is skipped where the ledger has none. M5-08 runs it on two machines.
"""

import argparse
import json
import platform
import random
import sys
import time

from receiptdb import Ledger
from receiptdb.importers import Point, import_points


class ListReader:
    store = "bench"
    prefix = "bench://local/points"

    def __init__(self, points):
        self.points = points

    def batches(self, size):
        for i in range(0, len(self.points), size):
            yield self.points[i:i + size]


def points(n: int, dim: int, seed: int = 8) -> list[Point]:
    rnd = random.Random(seed)
    return [Point(str(i), [rnd.uniform(-1, 1) for _ in range(dim)], {"text": f"passage {i} {rnd.random()}", "n": i})
            for i in range(n)]


def rate(n: int, fn) -> tuple[float, object]:
    started = time.perf_counter()
    out = fn()
    return round(n / (time.perf_counter() - started), 1), out


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--points", type=int, default=20_000)
    ap.add_argument("--dim", type=int, default=384)
    ap.add_argument("--sources", type=int, default=5_000, help="sources for the put_source / put_sources leg")
    ap.add_argument("--schema", default="receipt_bench_import")
    ap.add_argument("--out")
    args = ap.parse_args(argv)
    led = Ledger.connect(schema=args.schema)
    out: dict = {"points": args.points, "dim": args.dim, "host": platform.node(), "batched": hasattr(led, "put_sources")}
    try:
        led.init_schema(reset=True)
        pts = points(args.points, args.dim)
        model = f"bench:import-{args.dim}d"
        out["import_new_per_s"], r = rate(args.points, lambda: import_points(led, ListReader(pts), model))
        assert len(r.added) == args.points, r.summary()
        out["import_unchanged_per_s"], r = rate(args.points, lambda: import_points(led, ListReader(pts), model))
        assert len(r.unchanged) == args.points, r.summary()

        # The import loaded the table faster than autovacuum analyzes it: until it does (within a minute), single writes
        # plan from stale statistics, at a third of their speed. Analyzed here, so the comparison is of the two paths.
        led.conn.execute("ANALYZE records")
        labels = {"trust": "verified", "license": "internal"}
        texts = [(f"bench://one/{i}", f"source {i}") for i in range(args.sources)]
        out["put_source_per_s"], _ = rate(args.sources, lambda: [led.put_source(t, u, labels) for u, t in texts])
        if out["batched"]:
            many = [{"uri": f"bench://many/{i}", "text": f"source {i}", "labels": labels} for i in range(args.sources)]
            out["put_sources_per_s"], _ = rate(args.sources, lambda: [
                led.put_sources(many[i:i + 256]) for i in range(0, len(many), 256)])
        out["events"] = {r["op"]: r["n"] for r in led.conn.execute(
            "SELECT op, count(*) AS n FROM events WHERE op LIKE 'put_source%%' GROUP BY op")}
    finally:
        led.conn.execute(f"DROP SCHEMA IF EXISTS {args.schema} CASCADE")
        led.close()
    print(json.dumps(out, indent=2))
    if args.out:
        with open(args.out, "w") as f:
            json.dump(out, f, indent=2)
    return out


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
