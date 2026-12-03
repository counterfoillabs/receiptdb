"""What retention by archive-and-delete costs on a large event log, the alternative to partitioning in ADR-0008
(roadmap M2-13). python -m bench.events_retention [--events 5000000] [--delete 1000000] [--batch 50000]
Loads N events, then deletes the oldest D in batches (as an archive job would after exporting them), timing the
deletes, a plain VACUUM, the feed's page time meanwhile, and the table's size before, after the deletes and after
the vacuum. Writes bench/results-events-retention.json."""

import argparse
import json
import time
from pathlib import Path

from receiptdb import Ledger

from .harness import preflight, run_lock

SCHEMA = "receipt_bench_retention"
OUT = Path(__file__).parent / "results-events-retention.json"


def size(led) -> int:
    return led.conn.execute("SELECT pg_total_relation_size('events') AS b").fetchone()["b"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=5_000_000)
    ap.add_argument("--delete", type=int, default=1_000_000)
    ap.add_argument("--batch", type=int, default=50_000)
    args = ap.parse_args()
    with run_lock():
        preflight()
        led = Ledger.connect(schema=SCHEMA)
        led.init_schema(reset=True)
        t = time.perf_counter()
        led.conn.execute("""INSERT INTO events (op, record_id, detail, at)
                            SELECT 'derive', NULL, jsonb_build_object('kind', 'chunk', 'transform', 'split@1', 'n', g),
                                   now() - interval '400 days' + g * interval '6 seconds'
                            FROM generate_series(1, %s) g""", (args.events,))
        led.events(ops=None, limit=1)          # stamps every position (ADR-0017)
        led.conn.execute("VACUUM ANALYZE events")
        load_s, before = time.perf_counter() - t, size(led)
        cutoff = led.conn.execute("SELECT at FROM events ORDER BY id OFFSET %s LIMIT 1", (args.delete,)).fetchone()["at"]
        batches, t, worst = 0, time.perf_counter(), 0.0
        while True:
            b = time.perf_counter()
            n = led.conn.execute("""DELETE FROM events WHERE id IN (SELECT id FROM events WHERE at < %s ORDER BY id
                                    LIMIT %s)""", (cutoff, args.batch)).rowcount
            worst = max(worst, time.perf_counter() - b)
            if not n:
                break
            batches += 1
        delete_s, after_delete = time.perf_counter() - t, size(led)
        t = time.perf_counter()
        led.events(ops=None, limit=100)
        page_after_s = time.perf_counter() - t
        t = time.perf_counter()
        led.conn.execute("VACUUM events")
        vacuum_s, after_vacuum = time.perf_counter() - t, size(led)
        out = {"events": args.events, "deleted": args.delete, "batch": args.batch, "batches": batches,
               "load_s": round(load_s, 1), "delete_s": round(delete_s, 2), "worst_batch_s": round(worst, 3),
               "vacuum_s": round(vacuum_s, 2), "feed_page_after_delete_s": round(page_after_s, 3),
               "bytes_before": before, "bytes_after_delete": after_delete, "bytes_after_vacuum": after_vacuum}
        led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
        led.close()
    print(json.dumps(out, indent=2))
    OUT.write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
