"""How long migration 0012 (the change feed's own positions, ADR-0017) takes on a large event log (roadmap M2-14).
    python -m bench.feed_backfill [--events 1000000]
Builds a ledger at schema version 11 whose `events` holds N rows (realistic detail sizes, transaction IDs in
blocks as concurrent writers leave them), then times `init_schema()` bringing it to 12: the column, the backfill in
(txid, id) order, the two indexes, the dropped one and the function. Then the first feed page, which stamps
nothing (all numbered) and the steady-state cost of a page. Writes bench/results-feed-backfill.json."""

import argparse
import json
import time
from pathlib import Path

from receiptdb import Ledger, migrate

from .harness import preflight, run_lock

SCHEMA = "receipt_bench_feed_backfill"
OUT = Path(__file__).parent / "results-feed-backfill.json"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=1_000_000)
    args = ap.parse_args()
    with run_lock():
        preflight()
        led = Ledger.connect(schema=SCHEMA)
        led.init_schema(reset=True)
        t = time.perf_counter()
        led.conn.execute("""INSERT INTO events (op, record_id, detail, txid)
                            SELECT CASE WHEN g %% 50 = 0 THEN 'retract' ELSE 'derive' END, NULL,
                                   jsonb_build_object('kind', 'chunk', 'transform', 'split@1', 'n', g),
                                   ((pg_current_xact_id()::text::bigint) + g / 20)::text::xid8
                            FROM generate_series(1, %s) g""", (args.events,))
        load_s = time.perf_counter() - t
        # Back to version 11, as a 0.5 pre-release left it.
        led.conn.execute("DROP FUNCTION IF EXISTS receiptdb_stamp_feed()")
        led.conn.execute("DROP INDEX IF EXISTS events_feed_seq_idx")
        led.conn.execute("DROP INDEX IF EXISTS events_unstamped_idx")
        led.conn.execute("ALTER TABLE events DROP COLUMN feed_seq")
        led.conn.execute("CREATE INDEX events_feed_idx ON events (txid, id)")
        led.conn.execute("UPDATE schema_versions SET version = 11, ddl_hash = 'old' WHERE component = 'core'")
        led.conn.execute("VACUUM ANALYZE events")
        size_before = led.conn.execute("SELECT pg_total_relation_size('events') AS b").fetchone()["b"]
        t = time.perf_counter()
        led.init_schema()
        migrate_s = time.perf_counter() - t
        assert migrate.version(led.conn) == migrate.latest_version()
        t = time.perf_counter()
        first = led.events(ops=None, limit=100)
        first_page_s = time.perf_counter() - t
        t = time.perf_counter()
        for _ in range(20):
            led.events(after=first[-1]["id"], ops=None, limit=100)
        page_ms = (time.perf_counter() - t) / 20 * 1000
        size_after = led.conn.execute("SELECT pg_total_relation_size('events') AS b").fetchone()["b"]
        out = {"events": args.events, "load_s": round(load_s, 1), "migration_0012_s": round(migrate_s, 2),
               "first_page_s": round(first_page_s, 3), "steady_page_ms": round(page_ms, 2),
               "events_bytes_before": size_before, "events_bytes_after": size_after}
        led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
        led.close()
    print(json.dumps(out, indent=2))
    OUT.write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
