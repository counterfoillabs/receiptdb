"""The `erasure` workload (M5-46 piece 1): overlapping families, the operations clients run, every per-record table
read back.

**The data** (`ErasureWorkload.setup`). Documents d = 0..N-1, each a source at `uri(d)` with a token `token(d)` in
every text derived from it, so any read path's response can be searched for d's content without knowing its shape
(`client.Evidence`). Even documents name a data subject, which everything derived from them inherits; chunks carry
metadata with the token. Per document: its chunks (with vectors, and a durable copy in `vector_store`, written here as
sealed vectors would have it, so the erasure's second vector delete is exercised without an Enterprise server), a
summary of three chunks, a memory derived from the summary (three levels), an answer drawn from d's chunks and d+1's
(two documents), and a cross summary of d's and d+2's chunks with a memory under it (two documents, two levels). So a
record's ancestors A(r) are one or two documents, and erasing d erases every r with d in A(r), whichever erasure gets
there first. URIs are prefix-colliding by default (`doc://fault-1` ... `doc://fault-40`, prefixes of each other), so
verify-erasure's boundary match (#178) is exercised too; `colliding=False` gives the fixed-width ones
(`doc://fault-0000`) the prototype used before #178.

**The operations** (`erase_order`, `next_read`): the erasers' seeded order over every document, and each reader's
next read: a get (twice as often as each other path), explain or lineage of one of d's records (the source, two
chunks, the summary, the memory, or one of the three it shares), or a vector or keyword search near one of its
chunks; d is one erased in the last three seconds 70% of the time, so a stale answer would be read.

**The final state** (`final_state`, `record_check`). Every table of the ledger's core list (`Ledger.init_schema`'s
`core`, parsed from its source, so a table added there stops the run until it is classified here) is either per
record, and read per record, or named with why it holds nothing per record in this workload (the design's "Final
state" table)."""

from __future__ import annotations

import inspect
import random
import re

from psycopg import sql

from receiptdb.hashing import Hasher

LABELS = {"trust": "verified", "license": "internal"}
MODEL = "m@1"
DIM = 8
RECENT_SECONDS = 3.0
RECENT_SHARE = 0.7
READ_PATHS = ("get", "get", "explain", "lineage", "search", "keyword")

# The core tables, each per record (the columns naming the record) or not (with why).
PER_RECORD = {
    "records": "id", "vectors": "id", "vector_store": "id", "edges": "child, parent", "status_history": "record_id",
    "events": "record_id, detail", "rederive_queue": "record_id", "scan_verdicts": "record_id",
    "subject_candidates": "record_id", "held_erasures": "record_id", "supersessions": "old_id, new_id",
}
NOT_PER_RECORD = {
    "vectors_ready": "one flag for the schema", "settings": "keys and values, none per record",
    "holds": "by URI or subject; this workload places none (piece 2's holds workload)",
    "retention_requirements": "by kind; none set", "key_destructions": "gone since migration 0031 (M5-09 F2 B)",
    "webhook_dead_letters": "by event; no endpoint (piece 4's feed workload)",
    "subject_spellings": "by subject; the subjects workload's", "dsr_requests": "by subject; no DSR requests",
    "passage_totals": "replay checkpoints: a passage count per moment, none per record (GK-6, migration 0043)",
}
# Rows this workload never writes for a record: an erasure must not create any either.
ABSENT = {"rederive_queue": "record_id", "scan_verdicts": "record_id", "subject_candidates": "record_id",
          "held_erasures": "record_id", "supersessions": "old_id"}


def core_tables() -> list[str]:
    from receiptdb.ledger import Ledger
    m = re.search(r"core = \[(.*?)\]", inspect.getsource(Ledger.init_schema), re.S)
    if not m:
        raise SystemExit("workload.py: Ledger.init_schema has no `core = [...]` list to read the tables from")
    return re.findall(r'"(\w+)"', m.group(1))


def unclassified_tables(core: list[str] | None = None) -> list[str]:
    core = core_tables() if core is None else core
    return sorted(set(core) - set(PER_RECORD) - set(NOT_PER_RECORD))


def check_tables_classified() -> None:
    if missing := unclassified_tables():
        raise SystemExit(f"workload.py: classify the ledger's new core tables first: {missing}")


def uri(d: int, colliding: bool = True) -> str:
    return f"doc://fault-{d + 1}" if colliding else f"doc://fault-{d:04d}"


def token(d: int) -> str:
    return f"zq{d:04d}q"


def subject(d: int) -> str | None:
    """Even documents name a data subject, which every record derived from them inherits."""
    return f"person:fault-{d:04d}" if d % 2 == 0 else None


class ErasureWorkload:
    name = "erasure"
    invariants = ("E0", "E1", "E2", "E3", "E4", "E5", "E6")

    def __init__(self, docs: int = 40, chunks: int = 300, colliding: bool = True):
        if docs < 3:
            raise ValueError("the families overlap three documents wide: at least 3 documents")
        if chunks < 3:
            raise ValueError("a summary draws on three chunks: at least 3 chunks")
        self.n_docs, self.n_chunks, self.colliding = docs, chunks, colliding
        self.data: dict = {}

    # -- the data ---------------------------------------------------------------------------------------------------

    def setup(self, led, rng: random.Random) -> dict:
        """Write the documents into `led`'s schema (fresh); return {"docs": {uri: ...}, "records": {id: ...},
        "edges": {(child, parent)}}, also kept as `self.data`."""
        led.init_schema(reset=True)
        out: dict = {"docs": {}, "records": {}}
        n, colliding = self.n_docs, self.colliding

        def rec(rid, kind, payload, ancestors, vector=False):
            out["records"][rid] = {"kind": kind, "payload": payload, "A": sorted(ancestors), "vector": vector}

        ids_by_doc = {}
        for d in range(n):
            u, t = uri(d, colliding), token(d)
            labels = {**LABELS, **({"subjects": [subject(d)]} if subject(d) else {})}
            src = led.put_source(f"document {t} in full", u, labels)
            rec(src, "source", f"document {t} in full", [u])
            vecs = [[rng.uniform(-1, 1) for _ in range(DIM)] for _ in range(self.n_chunks)]
            texts = [f"{t} passage {i}" for i in range(self.n_chunks)]
            ids = led.derive_many([{"kind": "chunk", "payload": texts[i], "inputs": [src], "transform": "split@1",
                                    "embedding": vecs[i], "embedding_model": MODEL, "meta": {"page": i, "doc": t}}
                                   for i in range(self.n_chunks)])
            for i, rid in enumerate(ids):
                rec(rid, "chunk", texts[i], [u], vector=True)
            summ = led.derive("summary", f"{t} summary", ids[:3], "sum@1")
            rec(summ, "summary", f"{t} summary", [u])
            mem = led.derive("memory", f"{t} remembered", [summ], "mem@1")
            rec(mem, "memory", f"{t} remembered", [u])
            ids_by_doc[d] = ids
            out["docs"][u] = {"d": d, "token": t, "subject": subject(d), "source": src, "chunks": ids, "vecs": vecs,
                              "own": [src, *ids, summ, mem], "uri_h": None}
        for d in range(n):  # the records two documents share
            u, u1, u2 = uri(d, colliding), uri((d + 1) % n, colliding), uri((d + 2) % n, colliding)
            t, t1, t2 = token(d), token((d + 1) % n), token((d + 2) % n)
            ans = led.record_answer(f"what do {t} and {t1} say?", "they agree.",
                                    [ids_by_doc[d][0], ids_by_doc[(d + 1) % n][0]], "llm@1")
            rec(ans, "answer", None, [u, u1])  # its payload carries a timestamp: read back below
            cross = led.derive("summary", f"{t} {t2} compared", [ids_by_doc[d][1], ids_by_doc[(d + 2) % n][1]], "cmp@1")
            rec(cross, "summary", f"{t} {t2} compared", [u, u2])
            cmem = led.derive("memory", f"{t} {t2} remembered together", [cross], "mem@1")
            rec(cmem, "memory", f"{t} {t2} remembered together", [u, u2])
            out["docs"][u]["shared"] = [ans, cross, cmem]
        allids = list(out["records"])
        for r in led.conn.execute("SELECT id, payload, meta, subjects FROM records WHERE id = ANY(%s)", (allids,)):
            out["records"][r["id"]].update(payload=r["payload"], meta=r["meta"], subjects=r["subjects"])
        led.conn.execute("INSERT INTO vector_store (id, model, data) SELECT id, model, '\\x00'::bytea FROM vectors")
        out["edges"] = {(r["child"], r["parent"]) for r in led.conn.execute("SELECT child, parent FROM edges")}
        by_source = {i["source"]: u for u, i in out["docs"].items()}
        for r in led.conn.execute("SELECT record_id, detail FROM events WHERE op = 'put_source'"):
            if r["record_id"] in by_source:  # a source naming a subject is logged with its URI hashed already
                doc = out["docs"][by_source[r["record_id"]]]
                doc["uri_h"] = r["detail"].get("uri_h") or r["detail"]["uri"]
                out["records"][r["record_id"]]["put_uri"] = r["detail"].get("uri")  # as written: E1 reads it back
        self.data = out
        return out

    # -- the operations ---------------------------------------------------------------------------------------------

    def erase_order(self, rng: random.Random) -> list[str]:
        order = list(self.data["docs"])
        rng.shuffle(order)
        return order

    def next_read(self, rng: random.Random, recent: list[str]) -> dict:
        """The next read: `f` and the arguments `client.ApiClient.read` takes. `recent`: the documents whose erasure
        was invoked in the last `RECENT_SECONDS`."""
        docs = self.data["docs"]
        u = rng.choice(recent) if recent and rng.random() < RECENT_SHARE else rng.choice(list(docs))
        info = docs[u]
        f = rng.choice(READ_PATHS)
        if f in ("search", "keyword"):
            i = rng.randrange(2)
            return {"f": f, "doc": u, "chunk": i, "vector": info["vecs"][i], "model": MODEL,
                    "query": info["token"] if f == "keyword" else None}
        own = info["own"][:3] + info["own"][-2:]  # the source, two chunks, the summary, the memory
        rid = rng.choice(own + info["shared"])
        return {"f": f, "doc": u, "rid": rid, "own": rid in info["own"]}

    # -- the final state --------------------------------------------------------------------------------------------

    def final_state(self, conn, schema: str) -> dict:
        """Every per-record table's rows for the workload's records, and the log's rows for each document. `conn`: a
        direct connection (autocommit, dict rows); nothing of the product's code is used."""
        data = self.data
        ids = list(data["records"])
        conn.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        q = conn.execute
        st = {"records": {r["id"]: r for r in q(
                  "SELECT id, status, payload, uri, origins, meta, subjects FROM records WHERE id = ANY(%s)", (ids,))},
              "vectors": {r["id"] for r in q("SELECT id FROM vectors WHERE id = ANY(%s)", (ids,))},
              "vector_store": {r["id"] for r in q("SELECT id FROM vector_store WHERE id = ANY(%s)", (ids,))},
              "edges": {(r["child"], r["parent"]) for r in q(
                  "SELECT child, parent FROM edges WHERE child = ANY(%s) OR parent = ANY(%s)", (ids, ids))},
              "erased_history": {r["record_id"]: r["n"] for r in q(
                  "SELECT record_id, count(*) AS n FROM status_history WHERE new_status = 'erased' "
                  "AND record_id = ANY(%s) GROUP BY record_id", (ids,))},
              "absent": {}}
        for t, col in ABSENT.items():
            st["absent"][t] = q(sql.SQL("SELECT count(*) AS n FROM {} WHERE {} = ANY(%s)").format(
                sql.Identifier(t), sql.Identifier(col)), (ids,)).fetchone()["n"]
        st["put_uri"] = {r["record_id"]: r["uri"] for r in q(
            "SELECT record_id, detail->>'uri' AS uri FROM events WHERE op = 'put_source' AND record_id = ANY(%s)",
            (ids,))}
        st["erase_events"] = {}
        for r in q("SELECT id, at, detail->>'uri' AS h, (detail->>'count')::int AS n, detail->>'certificate' AS cert, "
                   "detail->'by_kind' AS by_kind FROM events WHERE op = 'erase' ORDER BY id"):
            st["erase_events"].setdefault(r["h"], []).append({"event": r["id"], "count": r["n"], "at": r["at"],
                                                              "certificate": r["cert"], "by_kind": r["by_kind"]})
        return st

    def check(self, history, st: dict, verify):
        from bench.faults.checker import check
        return check(history, self.data, st, verify)


def edges_by_record(holder: dict) -> dict[str, set]:
    """`holder["edges"]` indexed by each record they touch, built once and kept beside them (the per-record check
    reads it for every record: a scan of every edge per record was O(records x edges))."""
    edges = holder["edges"]
    cached = holder.get("_edges_by")
    if cached is None or cached[0] != (id(edges), len(edges)):
        index: dict[str, set] = {}
        for e in edges:
            for rid in e:
                index.setdefault(rid, set()).add(e)
        cached = holder["_edges_by"] = ((id(edges), len(edges)), index)
    return cached[1]


def record_check(rid: str, info: dict, erased: bool, st: dict, data: dict) -> list[str]:
    """What is wrong with one record, expected erased or as written: [] when nothing is."""
    bad = []
    r = st["records"].get(rid)
    if r is None:
        return ["the record row is gone"]
    if edges_by_record(st).get(rid, set()) != edges_by_record(data).get(rid, set()):
        bad.append("edges changed")
    if st["erased_history"].get(rid, 0) != (1 if erased else 0):
        bad.append(f"status_history has {st['erased_history'].get(rid, 0)} 'erased' rows")
    if erased:
        if r["status"] != "erased":
            bad.append(f"status {r['status']}")
        if r["payload"]:
            bad.append("payload kept")
        if r["meta"]:
            bad.append("meta kept")
        if any(not Hasher.is_hashed(x) for x in r["subjects"] or ()):
            bad.append("a subject in plaintext")
        if r["uri"] and not Hasher.is_hashed(r["uri"]):
            bad.append("uri in plaintext")
        if any(not Hasher.is_hashed(o) for o in r["origins"] or ()):
            bad.append("origins in plaintext")
        if rid in st["vectors"]:
            bad.append("vector kept")
        if rid in st["vector_store"]:
            bad.append("vector_store copy kept")
        if info["kind"] == "source" and not Hasher.is_hashed(st["put_uri"].get(rid) or "sha256:"):
            bad.append("the put_source event still names the URI")
    else:
        if r["status"] != "active":
            bad.append(f"status {r['status']}")
        if r["payload"] != info["payload"]:
            bad.append("payload changed")
        if r["meta"] != info["meta"]:
            bad.append("meta changed")
        if r["subjects"] != info["subjects"]:
            bad.append("subjects changed")
        if info["vector"] and rid not in st["vectors"]:
            bad.append("vector missing")
        if info["vector"] and rid not in st["vector_store"]:
            bad.append("vector_store copy missing")
        if info["kind"] == "source" and "put_uri" in info and st["put_uri"].get(rid) != info["put_uri"]:
            bad.append("the put_source event changed")
    return bad
