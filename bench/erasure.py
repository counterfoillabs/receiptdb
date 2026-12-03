"""Erasure at scale, under live load (roadmap M2-18).

    python -m bench.erasure [--subject-docs 1000] [--chunks-per-doc 50] [--background-docs 4000]
                            [--writers 4] [--searchers 4] [--out bench/results-erasure.json]

Loads a ledger where one data subject is spread over `subject-docs` sources of `chunks-per-doc` chunks, each
with its embedding (100,000 derived records by default), among `background-docs` other sources about nobody.
Then, while writers ingest new documents (derive_many) and searchers query, it erases the subject, and a
webhook deliverer (to an in-process receiver) delivers the erase event. Reports the erasure's time, how many
records it reached, the time from its commit to the webhook's delivery, the load's throughput and errors
before, during and after, and whether the target was met: the erasure and its webhook well inside GDPR's one
month (the target is ten minutes, so a deployment has days to spare for everything around it).
"""

import argparse
import json
import threading
import time
import uuid

import httpx
import numpy as np

from receiptdb import Ledger, Policy, config
from receiptdb.ledger import _vec

SCHEMA = "receipt_bench_erasure"
MODEL = "bench-erasure@64"
DIM = 64
SUBJECT = "person:dana@example.com"
TARGET_SECONDS = 600.0  # erasure plus webhook delivery; GDPR allows a month


def load(led: Ledger, subject_docs: int, chunks_per_doc: int, background_docs: int, rng) -> dict:
    """COPY the corpus in: sources, chunks and embeddings with their edges and vectors. Returns counts."""
    def rows():
        for d in range(subject_docs + background_docs):
            about = d < subject_docs
            uri = f"ticket://{'dana' if about else 'other'}/{d}"
            subjects = [SUBJECT] if about else []
            yield ("source", f"s{d}", f"document {d}", uri, "source", None, subjects, [uri], [])
            for c in range(chunks_per_doc):
                cid, eid = f"c{d}-{c}", f"e{d}-{c}"
                yield ("chunk", cid, f"passage {c} of document {d}", None, "split@1", None, subjects, [uri], [f"s{d}"])
                yield ("embedding", eid, "", None, f"embed:{MODEL}", MODEL, subjects, [uri], [cid])

    with led.conn.transaction(), led.conn.cursor() as cur:
        edges, vectors, n = [], [], 0
        with cur.copy("COPY records (kind, id, payload, uri, transform, embedding_model, subjects, origins, trust, "
                      "license, license_rank, ai_generated, pii, acl) FROM STDIN") as copy:
            for kind, rid, payload, uri, transform, model, subjects, origins, parents in rows():
                copy.write_row((kind, rid, payload, uri, transform, model, subjects, origins, 3, "internal", 0, False,
                                False, "[]"))
                edges += [(rid, p) for p in parents]
                if kind == "embedding":
                    vectors.append(rid)
                n += 1
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for e in edges:
                copy.write_row(e)
        vecs = rng.standard_normal((len(vectors), DIM)).astype(np.float32)
        with cur.copy("COPY vectors (id, model, embedding) FROM STDIN") as copy:
            for rid, v in zip(vectors, vecs):
                copy.write_row((rid, MODEL, _vec(v.tolist())))
        cur.execute("INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) ON CONFLICT DO NOTHING",
                    (MODEL,))
    led.conn.execute("ANALYZE records")
    led.conn.execute("ANALYZE edges")
    subject_records = subject_docs * (1 + 2 * chunks_per_doc)
    return {"records": n, "subject_records": subject_records}


class Load:
    """Writers ingesting new documents and searchers querying, each thread on its own connection."""

    def __init__(self, dsn: str, schema: str, writers: int, searchers: int, rng):
        self.dsn, self.schema = dsn, schema
        self.stop = threading.Event()
        self.ops: list[tuple[float, str, float]] = []  # (finished at, kind, seconds)
        self.errors: list[str] = []
        self.lock = threading.Lock()
        self.threads = [threading.Thread(target=self._write, daemon=True) for _ in range(writers)] + \
                       [threading.Thread(target=self._search, args=(rng.standard_normal(DIM).tolist(),), daemon=True)
                        for _ in range(searchers)]

    def __enter__(self):
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        for t in self.threads:
            t.join(timeout=60)

    def _record(self, kind: str, started: float) -> None:
        with self.lock:
            self.ops.append((time.perf_counter(), kind, time.perf_counter() - started))

    def _write(self) -> None:
        led = Ledger.connect(self.dsn, self.schema)
        rng = np.random.default_rng()
        try:
            while not self.stop.is_set():
                t = time.perf_counter()
                try:
                    src = led.put_source(f"new document {uuid.uuid4()}", f"wiki://new/{uuid.uuid4()}",
                                         {"trust": "verified", "license": "internal"})
                    led.derive_many([{"kind": "chunk", "payload": f"new passage {i} {uuid.uuid4()}", "inputs": [src],
                                      "transform": "split@1", "embedding": rng.standard_normal(DIM).tolist(),
                                      "embedding_model": MODEL} for i in range(20)])
                    self._record("write", t)
                except Exception as e:  # noqa: BLE001 - counted, the load goes on
                    with self.lock:
                        self.errors.append(f"write: {type(e).__name__}: {e}")
        finally:
            led.close()

    def _search(self, q: list[float]) -> None:
        led = Ledger.connect(self.dsn, self.schema)
        try:
            while not self.stop.is_set():
                t = time.perf_counter()
                try:
                    led.search_vector(q, MODEL, Policy(), 10)
                    self._record("search", t)
                except Exception as e:  # noqa: BLE001
                    with self.lock:
                        self.errors.append(f"search: {type(e).__name__}: {e}")
        finally:
            led.close()

    def window(self, start: float, end: float) -> dict:
        with self.lock:
            ops = [o for o in self.ops if start <= o[0] < end]
        span = max(end - start, 1e-9)
        out = {}
        for kind in ("write", "search"):
            lat = sorted(o[2] for o in ops if o[1] == kind)
            out[kind] = {"per_second": round(len(lat) / span, 1),
                         "p95_ms": round(1000 * lat[int(0.95 * (len(lat) - 1))], 1) if lat else None}
        return out


def erase_under_load(dsn: str | None = None, schema: str = SCHEMA, subject_docs: int = 1000, chunks_per_doc: int = 50,
                     background_docs: int = 4000, writers: int = 4, searchers: int = 4, settle: float = 10.0,
                     seed: int = 0) -> dict:
    from receiptdb import webhooks
    dsn = dsn or config.get("RECEIPTDB_DSN")  # the environment's, as every other bench (run-all.sh sets it)
    rng = np.random.default_rng(seed)
    led = Ledger.connect(dsn, schema)
    led.init_schema(reset=True)
    t = time.perf_counter()
    corpus = load(led, subject_docs, chunks_per_doc, background_docs, rng)
    corpus["load_s"] = round(time.perf_counter() - t, 1)
    delivered: dict = {}

    def receiver(request):
        for e in httpx.Response(200, content=request.content).json()["events"]:
            if e["op"] == "erase" and "at" not in delivered:
                delivered["at"] = time.perf_counter()
                delivered["count"] = e["detail"]["count"]
        return httpx.Response(204)

    target = webhooks.Target("http://receiver.test/", (webhooks.new_secret(),), ops=("erase",))
    hook = webhooks.default_endpoint(dsn, schema, target, client=httpx.Client(transport=httpx.MockTransport(receiver)))
    hook.idle = hook.max_idle = 0.2  # as this bench has polled since M2-18 (a server's default: 2 s, doubling to 30 s)
    deliverer = webhooks.Scheduler(dsn, [lambda connect: [hook]], workers=1)
    deliverer.start()
    with Load(dsn, schema, writers, searchers, rng) as live:
        time.sleep(settle)
        before_start, erase_start = time.perf_counter() - settle, time.perf_counter()
        cert = led.erase(subject=SUBJECT, reason="Art. 17 request #1")
        committed = time.perf_counter()
        deadline = committed + TARGET_SECONDS
        while "at" not in delivered and time.perf_counter() < deadline:
            time.sleep(0.05)
        time.sleep(settle)
        after_end = time.perf_counter()
    deliverer.stop()
    left = led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND subjects <> '{}' "
                            "AND %s = ANY(subjects)", (SUBJECT,)).fetchone()["n"]
    vectors_left = led.conn.execute(
        "SELECT count(*) AS n FROM vectors v JOIN records r ON r.id = v.id WHERE r.status = 'erased'").fetchone()["n"]
    led.close()
    erase_s = committed - erase_start
    delivery_s = delivered["at"] - committed if "at" in delivered else None
    total = erase_s + (delivery_s if delivery_s is not None else TARGET_SECONDS)
    return {
        "corpus": corpus, "writers": writers, "searchers": searchers,
        "erase": {"seconds": round(erase_s, 2), "records": len(cert.records),
                  "records_left_about_the_subject": left, "vectors_left_of_erased_records": vectors_left},
        "webhook": {"delivered_after_commit_s": round(delivery_s, 2) if delivery_s is not None else None,
                    "count_in_event": delivered.get("count")},
        "load": {"before": live.window(before_start, erase_start), "during": live.window(erase_start, committed),
                 "after": live.window(committed, after_end), "errors": len(live.errors), "first_errors": live.errors[:5]},
        "target_seconds": TARGET_SECONDS, "met": total <= TARGET_SECONDS and left == 0 and vectors_left == 0,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--subject-docs", type=int, default=1000)
    ap.add_argument("--chunks-per-doc", type=int, default=50)
    ap.add_argument("--background-docs", type=int, default=4000)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--searchers", type=int, default=4)
    ap.add_argument("--out", default="bench/results-erasure.json")
    args = ap.parse_args()
    out = erase_under_load(subject_docs=args.subject_docs, chunks_per_doc=args.chunks_per_doc,
                           background_docs=args.background_docs, writers=args.writers, searchers=args.searchers)
    print(json.dumps(out, indent=2))
    with open(args.out, "w") as f:
        json.dump(out, f, indent=2)
    led = Ledger.connect(schema=SCHEMA)
    led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
    led.close()


if __name__ == "__main__":
    main()
