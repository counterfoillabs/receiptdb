"""Named target (areas 1 and 3): which operations in the soak's mix slow down as the ledger grows?

Builds a soak-shaped corpus through the library (bench/soak.py's mix: mixed readers, 20% of documents
about a subject, 12-word chunks from the soak vocabulary, answers on search hits, some retractions and
relabels), then runs each soak operation once with every statement EXPLAIN ANALYZEd first, all rolled
back. Reports, per operation, total statement time, and the statements that scan a whole table.
    RECEIPTDB_HUNT=1 python -m tests.hunt.probe_soak_ops [docs ...]
Unconfirmed, laptop."""

import random
import re
import sys
import time

import psycopg

from bench.soak import WORDS
from receiptdb import HashEmbedder, Ledger, Policy
from tests import isolation

isolation.install()

EMB = HashEmbedder()
SCHEMA = "receipt_test_hunt_soak"
LABELS = {"trust": "verified", "license": "internal"}


def grow(led: Ledger, rnd: random.Random, docs: int, state: dict) -> None:
    """Add `docs` documents the way the soak does, in batches (derive_many + embed_many)."""
    for _ in range(docs):
        uri = f"soak://h/{rnd.getrandbits(40):x}"
        readers = rnd.choice([["*"], ["group:eng"], ["group:hr"]])
        subjects = [f"person:p{rnd.randrange(50)}"] if rnd.random() < 0.2 else []
        src = led.put_source(f"doc {uri}", uri, {**LABELS, "readers": readers, "subjects": subjects})
        texts = [" ".join(rnd.choices(WORDS, k=12)) for _ in range(rnd.randint(2, 6))]
        ids = led.derive_many([{"kind": "chunk", "payload": t, "inputs": [src], "transform": "split@1"} for t in texts])
        led.embed_many(ids, EMB)
        state["docs"].append((uri, ids))
        if rnd.random() < 0.5:  # searches that found something were answered half the time
            led.record_answer("q", "soak", ids[:2], "agent@1", asked_by="user1")
        if rnd.random() < 0.15 and len(state["docs"]) > 10:
            old, _ = state["docs"].pop(rnd.randrange(len(state["docs"]) - 5))
            led.retract(old, "soak")
        if rnd.random() < 0.1:
            led.relabel(rnd.choice(state["docs"])[0], {"readers": rnd.choice([["*"], ["group:legal"]])}, "soak")


def traced(led: Ledger, fn) -> dict:
    """Run fn() inside a rolled-back transaction; EXPLAIN ANALYZE each statement before running it."""
    out = {"statements": 0, "ms": 0.0, "scans": []}
    orig = psycopg.Cursor.execute

    def execute(self, query, params=None, **kw):
        text = query.as_string(self.connection) if hasattr(query, "as_string") else str(query)
        head = text.lstrip().split(None, 1)[0].upper() if text.strip() else ""
        if head in ("SELECT", "WITH", "INSERT", "UPDATE", "DELETE"):
            with self.connection.transaction(force_rollback=True):
                rows = orig(self, "EXPLAIN (ANALYZE, FORMAT JSON) " + text, params).fetchall()
            plan = rows[0][0] if not isinstance(rows[0], dict) else rows[0]["QUERY PLAN"]
            ms = plan[0]["Execution Time"] + plan[0]["Planning Time"]
            out["statements"] += 1
            out["ms"] += ms
            for rel in _seq_scans(plan[0]["Plan"]):
                out["scans"].append((rel[0], rel[1], round(ms, 1), re.sub(r"\s+", " ", text)[:90]))
        return orig(self, query, params, **kw)

    psycopg.Cursor.execute = execute
    try:
        with led.conn.transaction(force_rollback=True):
            fn()
    finally:
        psycopg.Cursor.execute = orig
    return out


def _seq_scans(node, found=None):
    found = [] if found is None else found
    if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") in ("records", "vectors", "edges", "events",
                                                                           "status_history"):
        loops = node.get("Actual Loops", 1)
        found.append((node["Relation Name"], int(node.get("Actual Rows", 0) + node.get("Rows Removed by Filter", 0)) * loops))
    for child in node.get("Plans", []):
        _seq_scans(child, found)
    return found


def operations(led: Ledger, rnd: random.Random, state: dict) -> dict:
    q = " ".join(rnd.choices(WORDS, k=3))
    qv = EMB.embed(q)
    uri, ids = state["docs"][-1]
    return {
        "ingest (source, chunks, embeddings)": lambda: grow(led, random.Random(7), 1, {"docs": list(state["docs"])}),
        "search vector, public": lambda: led.search_vector(qv, EMB.model, Policy(), 5),
        "search vector, eng": lambda: led.search_vector(qv, EMB.model, Policy(principals=("group:eng",)), 5),
        "search hybrid, public": lambda: led.search_hybrid(q, qv, EMB.model, Policy(), 5, mode="hybrid"),
        "search hybrid, hr+eng": lambda: led.search_hybrid(q, qv, EMB.model, Policy(principals=("group:hr", "group:eng")), 5,
                                                           mode="hybrid"),
        "record answer": lambda: led.record_answer(q, "soak", ids[:2], "agent@1", asked_by="user1"),
        "retract a document": lambda: led.retract(uri, "soak"),
        "relabel a document": lambda: led.relabel(uri, {"readers": ["group:legal"]}, "soak"),
        "erase a subject": lambda: led.erase(subject=f"person:p{rnd.randrange(50)}", reason="soak"),
        "followups, limit 50": lambda: led.followups(limit=50),
    }


def main() -> None:
    sizes = [int(x) for x in sys.argv[1:]] or [2000, 8000]
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    rnd = random.Random(1)
    state = {"docs": []}
    have = 0
    report = {}
    for size in sizes:
        t = time.perf_counter()
        grow(led, rnd, size - have, state)
        have = size
        led.conn.execute("ANALYZE")
        rows = led.conn.execute("SELECT count(*) AS n FROM records").fetchone()["n"]
        print(f"--- {size} documents, {rows} records (built in {time.perf_counter() - t:.0f} s)", flush=True)
        for name, fn in operations(led, random.Random(size), state).items():
            r = traced(led, fn)
            report.setdefault(name, []).append(r["ms"])
            big = [s for s in r["scans"] if s[1] > 1000]
            print(f"{name:38} {r['statements']:3} statements {r['ms']:8.1f} ms"
                  + ("".join(f"\n      seq scan {rel} ({n:,} rows, {ms} ms): {sql}" for rel, n, ms, sql in big)), flush=True)
    print("\ngrowth, last size / first size:")
    for name, ms in report.items():
        print(f"  {name:38} {ms[-1] / max(ms[0], 0.01):6.1f}x   ({' -> '.join(f'{x:.1f}' for x in ms)} ms)")
    led.close()
    isolation.drop_schemas()


if __name__ == "__main__":
    main()
