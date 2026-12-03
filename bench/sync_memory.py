"""A connector pass's memory and time against the size of its sync state (roadmap M4-28, ADR-0030's amendment B, BZ-6).
Usage:
    python -m bench.sync_memory [--rows 200000] [--readers 20] [--out bench/results-sync-memory.json]
Needs ReceiptDB Enterprise installed (`make install-ee`) and Postgres (`make up`); it issues itself a throwaway
licence, as the Enterprise tests do, so no real key is involved.

The state a connector with a change feed leaves after syncing `--rows` documents, each readable by `--readers` users
(the gap review's probe: 200,000 rows, 20 readers each), written straight into `ee_sync_state` with its cursor and
status rows, so no document is embedded. The connector is an in-process fake with no network: its listing yields the
same documents unchanged, its feed what each row asks. Each row runs one pass in a fresh process and reports the
process's peak RSS before the pass (imports, the engine, the hash embedder) and after it, the difference, and the
pass's time:
    incremental   a watcher's pass with an empty feed (every 60 s under `--watch`)
    sharing       a pass whose feed names `--changes` documents, read again and found unchanged (the drain's pages)
    full          the backstop: the whole listing compared with the state, every document unchanged
    new           a full sync that also finds `--new` documents the state doesn't hold: fetched, chunked and embedded
                  in batches of 64 (the embedding model's working memory is in this one)
`--embed-model` loads the embedder the watcher would (default `hash`, which loads nothing; the image's default is
BAAI/bge-small-en-v1.5): its weight is in every row's `rss_before_mb`.
`--pooler transaction` runs the passes with RECEIPTDB_POOLER=transaction (the sync's own connection is direct in both:
`Ledger.connect` refuses a transaction pooler for it). Writes bench/results-sync-memory.json.
"""

import argparse
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path

from bench.harness import licensed

SCHEMA = "receipt_bench_sync_memory"
OUT = Path(__file__).parent / "results-sync-memory.json"
NAME = "probe"
MODES = ("incremental", "sharing", "full", "new")


def _peak() -> int:
    """This process's peak RSS in bytes (`ru_maxrss` is bytes on macOS, KiB on Linux)."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def readers(i: int, n: int) -> list[str]:
    return sorted(f"user:u{(i * 7 + j) % 5000}@acme.com" for j in range(n))


class Probe:
    """A connector with a change feed and no network: `rows` documents, each the version the state holds; the feed
    names `changes` of them (read again, found unchanged), or nothing."""
    name = NAME
    feed = None
    scope = None

    def __init__(self, rows: int, n_readers: int, changes: int = 0, new: int = 0):
        self.rows, self.n_readers, self.n_changes, self.new = rows, n_readers, changes, new
        self.incomplete: list[str] = []

    def doc(self, i: int):
        from receiptdb_ee.connectors.base import RemoteDocument
        r = readers(i, self.n_readers)
        return RemoteDocument(f"d{i:07d}", f"https://probe.example/d{i:07d}", f"d{i}", "v1",
                              r)

    def list_documents(self, folder=None):
        for i in range(self.rows + self.new):
            yield self.doc(i)

    def start_cursor(self):
        return "c0"

    def listing_cursor(self):
        return None

    def changes(self, cursor):
        from receiptdb_ee.connectors.base import Change, ChangePage
        return ChangePage([Change(f"d{i:07d}", "file", version="v1") for i in range(self.n_changes)], "c0", True)

    def get_document(self, remote_id, within=None):
        return self.doc(int(remote_id[1:]))

    def fetch_text(self, doc):
        return (f"Document {doc.id} of the probe connector. " * 40 + "\n\n") * 4  # about 8 KB, four chunks


def seed(rows: int, n_readers: int) -> None:
    from receiptdb import Ledger
    from receiptdb_ee.schema import apply
    led = Ledger.connect(schema=SCHEMA)
    try:
        led.init_schema(reset=True)
        apply(led.conn, "connectors")
        with led.conn.cursor() as cur:
            with cur.copy("COPY ee_sync_state (connector, remote_id, uri, version, readers, source_id, source_labels) "
                          "FROM STDIN") as copy:
                for i in range(rows):
                    copy.write_row((NAME, f"d{i:07d}", f"https://probe.example/d{i:07d}", "v1",
                                    json.dumps(readers(i, n_readers)), f"src{i}", "{}"))
        led.conn.execute("INSERT INTO ee_sync_cursor (connector, cursor, last_full_at) VALUES (%s, 'c0', now())", (NAME,))
        led.conn.execute("ANALYZE ee_sync_state")
    finally:
        led.close()


def child(mode: str, rows: int, n_readers: int, changes: int, new: int, embed_model: str) -> dict:
    """One pass in this process: the peak RSS before and after, and its time."""
    from receiptdb import Ledger
    from receiptdb.embedders import embedder_from_spec
    from receiptdb_ee.connectors import SyncEngine
    led = Ledger.connect(schema=SCHEMA)
    led.conn.execute("DELETE FROM ee_sync_dirty")
    led.conn.execute("UPDATE ee_sync_cursor SET cursor = 'c0', last_full_at = now()")
    embedder = embedder_from_spec(embed_model)
    embedder.embed("warm the model up")
    engine = SyncEngine(led, Probe(rows, n_readers, changes if mode == "sharing" else 0, new if mode == "new" else 0),
                        embedder)
    before = _peak()
    t = time.perf_counter()
    report = engine.sync(full=True if mode in ("full", "new") else None)
    seconds = time.perf_counter() - t
    after = _peak()
    led.close()
    return {"mode": mode, "pass_mode": report.mode, "outcome": report.outcome, "unchanged": report.unchanged,
            "added": len(report.added),
            "permissions_changed": len(report.permissions_changed), "seconds": round(seconds, 2),
            "rss_before_mb": round(before / 2**20, 1), "rss_peak_mb": round(after / 2**20, 1),
            "rss_added_mb": round((after - before) / 2**20, 1)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=200_000)
    ap.add_argument("--readers", type=int, default=20)
    ap.add_argument("--changes", type=int, default=2_000, help="documents the `sharing` pass's feed names")
    ap.add_argument("--new", type=int, default=640, help="documents the `new` pass finds and writes")
    ap.add_argument("--embed-model", default="hash")
    ap.add_argument("--pooler", choices=("session", "transaction"), default="session")
    ap.add_argument("--modes", default=",".join(MODES))
    ap.add_argument("--label", default="", help="a note kept with the results (the commit measured)")
    ap.add_argument("--out", type=Path, default=OUT)
    ap.add_argument("--child", choices=MODES, help=argparse.SUPPRESS)
    args = ap.parse_args()
    licensed("connectors")
    if args.child:
        print(json.dumps(child(args.child, args.rows, args.readers, args.changes, args.new, args.embed_model)))
        return
    seed(args.rows, args.readers)
    env = {**os.environ, "RECEIPTDB_POOLER": args.pooler}
    results = []
    for mode in args.modes.split(","):
        out = subprocess.run([sys.executable, "-m", "bench.sync_memory", "--child", mode, "--rows", str(args.rows),
                              "--readers", str(args.readers), "--changes", str(args.changes), "--new", str(args.new),
                              "--embed-model", args.embed_model],
                             env=env, capture_output=True, text=True, check=True)
        row = json.loads(out.stdout.strip().splitlines()[-1])
        results.append(row)
        print(json.dumps(row), flush=True)
    doc = {"rows": args.rows, "readers": args.readers, "changes": args.changes, "new": args.new,
           "embed_model": args.embed_model, "pooler": args.pooler,
           "label": args.label, "results": results}
    args.out.write_text(json.dumps(doc, indent=2) + "\n")


if __name__ == "__main__":
    main()
