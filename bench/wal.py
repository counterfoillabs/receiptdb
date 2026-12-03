"""Where the write-ahead log goes (roadmap M2-25, perf lever P14): WAL per chunk, by table and index.

    python -m bench.wal [--preload 50000] [--chunks 2000] [--batch-chunks 20000] [--out bench/results-wal.json]

Preloads a ledger so its indexes have a realistic depth, then measures two write paths: one chunk at a time
(put_source per 20 chunks, derive, put_embedding) and derive_many in batches of 1,000 (chunk and embedding
items). Each path runs twice: right after a CHECKPOINT, when the first change to every page writes a
full-page image (what the realism suite's "write path" measures), and again straight after, when those
pages have been imaged already (the steady state of a long ingest). Then the post-checkpoint case once
more with wal_compression = lz4. pg_walinspect's pg_get_wal_block_info attributes each block's change
data and full-page image to its relation (indexes and TOAST named for what they belong to); records with
no block (commits and the like) and record headers are reported apart. Needs Postgres 16+, superuser for
pg_walinspect and ALTER SYSTEM. Writes `--out` (JSON) and prints a table per run.
"""

import argparse
import json
import uuid
from collections import defaultdict

import numpy as np

from receiptdb import Ledger
from receiptdb.ledger import record_id

from .bench import MODEL, Data, bulk_load

SCHEMA = "receipt_bench_wal"


def lsn(conn) -> str:
    return conn.execute("SELECT pg_current_wal_insert_lsn()::text AS l").fetchone()["l"]


def one_at_a_time(led: Ledger, vecs: np.ndarray) -> None:
    src = None
    for i, v in enumerate(vecs):
        if i % 20 == 0:
            src = led.put_source(f"doc {uuid.uuid4()}", f"bench://wal/{uuid.uuid4()}",
                                 {"trust": "verified", "license": "internal", "readers": ["group:a"]})
        chunk = led.derive("chunk", f"chunk {i} {uuid.uuid4()}", [src], "bench:split@1")
        led.put_embedding(chunk, v.tolist(), MODEL)


def batched(led: Ledger, vecs: np.ndarray, batch: int = 1000) -> None:
    for start in range(0, len(vecs), batch):
        src = led.put_source(f"batch doc {uuid.uuid4()}", f"bench://wal/{uuid.uuid4()}",
                             {"trust": "verified", "license": "internal", "readers": ["group:a"]})
        items = []
        for i in range(start, min(start + batch, len(vecs))):
            text = f"batch chunk {i} {uuid.uuid4()}"
            cid = record_id("chunk", text, [src], "bench:split@1", None)
            items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"})
            items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                          "embedding": vecs[i].tolist(), "embedding_model": MODEL})
        led.derive_many(items)


def breakdown(conn, start: str, end: str, chunks: int) -> dict:
    """Bytes per chunk between two LSNs, by relation, split into change data and full-page images."""
    total = int(conn.execute("SELECT pg_wal_lsn_diff(%s, %s) AS b", (end, start)).fetchone()["b"])
    rows = conn.execute(
        """WITH b AS (
               SELECT start_lsn, block_id, record_length, block_data_length, block_fpi_length,
                      -- the default tablespace is 0 to pg_filenode_relation, its OID in the WAL
                      pg_filenode_relation(CASE WHEN reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default')
                                                THEN 0 ELSE reltablespace END, relfilenode) AS rel
               FROM pg_get_wal_block_info(%s, %s)
               WHERE reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())),
           per_record AS (  -- what each record carries besides its blocks' data and images: header, main data
               SELECT start_lsn, max(record_length) - sum(block_data_length + block_fpi_length) AS overhead
               FROM b GROUP BY start_lsn)
           SELECT coalesce(
                      (SELECT t.relname || ' (' || c.relname || ')' FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
                       JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indexrelid = b.rel),
                      (SELECT t.relname || ' (TOAST)' FROM pg_class t WHERE t.reltoastrelid = b.rel),
                      (SELECT relname FROM pg_class WHERE oid = b.rel),
                      'unknown') AS relation,
                  sum(block_data_length) AS data, sum(block_fpi_length) AS fpi,
                  sum(CASE WHEN block_id = 0 THEN r.overhead ELSE 0 END) AS overhead
           FROM b JOIN per_record r USING (start_lsn) GROUP BY 1""", (start, end)).fetchall()
    attributed = sum(int(r["data"]) + int(r["fpi"]) + int(r["overhead"]) for r in rows)
    by_rel = sorted(({"relation": r["relation"], "data": round(int(r["data"]) / chunks),
                      "full_page_images": round(int(r["fpi"]) / chunks), "record_overhead": round(int(r["overhead"]) / chunks),
                      "total": round((int(r["data"]) + int(r["fpi"]) + int(r["overhead"])) / chunks)} for r in rows),
                    key=lambda x: -x["total"])
    tables = defaultdict(int)
    for r in by_rel:
        tables[r["relation"].split(" (")[0]] += r["total"]
    return {"WAL_bytes_per_chunk": round(total / chunks),
            "full_page_images_per_chunk": round(sum(int(r["fpi"]) for r in rows) / chunks),
            "no_block_records_per_chunk": round((total - attributed) / chunks),  # commits, and the like
            "by_table_with_its_indexes": dict(sorted(tables.items(), key=lambda kv: -kv[1])),
            "by_relation": by_rel}


def run(led: Ledger, name: str, write, vecs: np.ndarray, checkpoint: bool) -> dict:
    if checkpoint:
        led.conn.execute("CHECKPOINT")
    start = lsn(led.conn)
    write(led, vecs)
    out = breakdown(led.conn, start, lsn(led.conn), len(vecs))
    print(f"\n== {name}: {out['WAL_bytes_per_chunk']} B/chunk "
          f"(full-page images {out['full_page_images_per_chunk']}, no-block records {out['no_block_records_per_chunk']})")
    for r in out["by_relation"][:14]:
        print(f"   {r['total']:>6}  {r['relation']}  (data {r['data']}, images {r['full_page_images']}, "
              f"overhead {r['record_overhead']})")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--preload", type=int, default=50_000)
    ap.add_argument("--chunks", type=int, default=2_000, help="chunks for the one-at-a-time path")
    ap.add_argument("--batch-chunks", type=int, default=20_000, help="chunks for the derive_many path")
    ap.add_argument("--out", default="bench/results-wal.json")
    args = ap.parse_args()
    rng = np.random.default_rng(0)
    data = Data("clustered", 384, rng)
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    led.conn.execute("CREATE EXTENSION IF NOT EXISTS pg_walinspect")
    bulk_load(led, data, args.preload)
    results: dict = {"preloaded_chunks": args.preload,
                     "settings": dict(led.conn.execute(
                         "SELECT string_agg(name || '=' || setting, ', ') AS s FROM pg_settings "
                         "WHERE name IN ('wal_compression', 'full_page_writes', 'checkpoint_timeout')").fetchone())}
    for name, write, n in (("one at a time", one_at_a_time, args.chunks), ("derive_many", batched, args.batch_chunks)):
        results[name] = {"after a checkpoint": run(led, f"{name}, after a checkpoint", write, data.sample(n), True),
                         "steady state": run(led, f"{name}, steady state", write, data.sample(n), False)}
    # Compression, compared back to back after a checkpoint each (the indexes have grown since the runs above,
    # so those aren't the baseline): first as configured, then lz4.
    compression = led.conn.execute("SHOW wal_compression").fetchone()["wal_compression"]
    try:
        for name, write, n in (("one at a time", one_at_a_time, args.chunks), ("derive_many", batched, args.batch_chunks)):
            for setting in (compression, "lz4"):
                led.conn.execute(f"ALTER SYSTEM SET wal_compression = '{setting}'")
                led.conn.execute("SELECT pg_reload_conf()")
                results[name][f"after a checkpoint, wal_compression={setting} (paired)"] = run(
                    led, f"{name}, after a checkpoint, wal_compression={setting}", write, data.sample(n), True)
    finally:
        led.conn.execute(f"ALTER SYSTEM SET wal_compression = '{compression}'")
        led.conn.execute("SELECT pg_reload_conf()")
    led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
    with open(args.out, "w") as f:
        json.dump(results, f, indent=2, default=str)
    led.close()


if __name__ == "__main__":
    main()
