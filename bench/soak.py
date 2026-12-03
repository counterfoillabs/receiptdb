"""Soak test: mixed load against the HTTP API for a long time, watching for leaks and slowdowns.

    python -m bench.soak --minutes 1440 --workers 8          # a day
    python -m bench.soak --minutes 20                        # a quick check

Starts `receipt serve` in a subprocess on its own schema, runs workers that ingest, search (vector
and hybrid), record answers, retract, relabel and erase, and every `--every` seconds records: server
memory (RSS), database connections, table and index size, dead rows, and request latency (p50, p95)
and errors. Writes bench/results-soak.json and prints one line per sample. A healthy run has flat
memory and connections, latency that doesn't creep up, and no errors.

By default the server runs without a search index, so the latency trend measures exact search as
well as the operations' own growth (docs/benchmarks.md says which is which). `--auto-index` starts the
server with RECEIPTDB_AUTO_INDEX=on, so it builds the index once the corpus needs one, as the
quick-start kit does.
"""

import argparse
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx
import psycopg

from receiptdb import HashEmbedder, Ledger
from receiptdb.ledger import DEFAULT_DSN

SCHEMA = "receipt_soak"
KEY = "soak-key"
EMB = HashEmbedder()
WORDS = ("policy expense travel monitor laptop vpn contract notice liability salary review budget roadmap "
         "invoice vendor security incident onboarding benefits holiday").split()


def rss_mb(pid: int) -> float:
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return int(out or 0) / 1024


class Load:
    def __init__(self, base: str):
        self.http = httpx.Client(base_url=base, headers={"Authorization": f"Bearer {KEY}"}, timeout=60)
        self.lat: list[float] = []
        self.errors: list[str] = []
        self.ops = 0
        self.lock = threading.Lock()
        self.stop = threading.Event()

    def call(self, method, path, **kw):
        t = time.perf_counter()
        try:
            r = self.http.request(method, path, **kw)
            if r.status_code >= 500:
                self._error(f"{method} {path} {r.status_code} {r.text[:200]}")
            return r if r.status_code < 400 else None  # a 4xx (e.g. a retracted input) is expected under churn
        except httpx.HTTPError as e:
            self._error(f"{method} {path} {type(e).__name__}: {e}")
            return None
        finally:
            with self.lock:
                self.lat.append(time.perf_counter() - t)
                self.ops += 1

    def _error(self, msg):
        with self.lock:
            self.errors.append(msg)

    def worker(self, n: int):
        rnd = random.Random(n)
        docs = []
        while not self.stop.is_set():
            op = rnd.random()
            if op < 0.25 or len(docs) < 5:  # ingest a document with a few chunks
                uri = f"soak://w{n}/{rnd.getrandbits(40):x}"
                readers = rnd.choice([["*"], ["group:eng"], ["group:hr"]])
                subject = [f"person:p{rnd.randrange(50)}"] if rnd.random() < 0.2 else []
                r = self.call("POST", "/v1/sources", json={"uri": uri, "text": f"doc {uri}", "labels": {
                    "trust": "verified", "license": "internal", "readers": readers, "subjects": subject}})
                if not r:
                    continue
                texts = [" ".join(rnd.choices(WORDS, k=12)) for _ in range(rnd.randint(2, 6))]
                r = self.call("POST", "/v1/records/batch", json={"items": [
                    {"kind": "chunk", "payload": t, "inputs": [r.json()["id"]], "transform": "split@1"} for t in texts]})
                if r:
                    ids = r.json()["ids"]
                    self.call("POST", "/v1/embeddings", json={"model": EMB.model, "items": [
                        {"record_id": i, "vector": EMB.embed(t)} for i, t in zip(ids, texts)]})
                    docs.append((uri, ids))
            elif op < 0.65:  # search, sometimes hybrid, as some caller
                q = " ".join(rnd.choices(WORDS, k=3))
                r = self.call("POST", "/v1/search", json={
                    "vector": EMB.embed(q), "model": EMB.model, "k": 5, "query": q,
                    "mode": rnd.choice(["vector", "hybrid"]),
                    "policy": {"principals": rnd.choice([[], ["group:eng"], ["group:hr", "group:eng"]])}})
                if r and r.json()["hits"] and rnd.random() < 0.5:
                    self.call("POST", "/v1/answers", json={"question": q, "answer": "soak", "transform": "agent@1",
                                                           "inputs": [h["id"] for h in r.json()["hits"][:2]],
                                                           "asked_by": f"user{n}"})
            elif op < 0.8 and docs:
                uri, _ = docs.pop(rnd.randrange(len(docs)))
                self.call("POST", "/v1/retract", json={"uri": uri, "reason": "soak"})
            elif op < 0.9 and docs:
                uri, _ = rnd.choice(docs)
                self.call("POST", "/v1/relabel", json={"uri": uri, "reason": "soak",
                                                        "labels": {"readers": rnd.choice([["*"], ["group:legal"]])}})
            elif op < 0.93:
                self.call("POST", "/v1/erase", json={"subject": f"person:p{rnd.randrange(50)}", "reason": "soak"})
            else:
                self.call("GET", "/v1/followups", params={"limit": 50})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=20)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--every", type=float, default=60)
    ap.add_argument("--port", type=int, default=8390)
    ap.add_argument("--out", default="bench/results-soak.json")
    ap.add_argument("--auto-index", action="store_true", help="let the server build the search index (RECEIPTDB_AUTO_INDEX=on)")
    args = ap.parse_args()

    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    led.close()
    env = {**os.environ, "RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS": "off",
           "RECEIPTDB_AUTO_INDEX": "on" if args.auto_index else "off"}
    # The server's log to a file, never a pipe nobody reads: a full pipe blocks its next log line and so every
    # request behind it (12.5's soak hung a minute in, 2026-10-14).
    server_log = tempfile.TemporaryFile()
    server = subprocess.Popen([sys.executable, "-m", "receiptdb", "--schema", SCHEMA, "serve", "--port", str(args.port)],
                              env=env, stdout=subprocess.DEVNULL, stderr=server_log)
    base = f"http://127.0.0.1:{args.port}"
    for _ in range(100):
        try:
            if httpx.get(f"{base}/health").status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.2)
    else:  # never answered: a soak against a dead server only measures connection errors
        server.kill()
        server_log.seek(0)
        raise SystemExit("the server didn't start:\n" + server_log.read().decode()[-2000:])
    load = Load(base)
    threads = [threading.Thread(target=load.worker, args=(n,), daemon=True) for n in range(args.workers)]
    for t in threads:
        t.start()
    admin = psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN), autocommit=True)
    samples, end = [], time.time() + args.minutes * 60
    try:
        while time.time() < end:
            time.sleep(min(args.every, max(end - time.time(), 0.1)))
            with load.lock:
                lat, load.lat = load.lat, []
                errors, load.errors = load.errors, []
                ops = load.ops
            db = admin.execute(
                """SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()) AS connections,
                          (SELECT sum(pg_total_relation_size(c.oid)) FROM pg_class c JOIN pg_namespace n
                             ON n.oid = c.relnamespace WHERE n.nspname = %s) AS bytes,
                          (SELECT sum(n_dead_tup) FROM pg_stat_user_tables WHERE schemaname = %s) AS dead,
                          (SELECT sum(n_live_tup) FROM pg_stat_user_tables WHERE schemaname = %s) AS live""",
                (SCHEMA, SCHEMA, SCHEMA)).fetchone()
            s = {"t_min": round((args.minutes * 60 - (end - time.time())) / 60, 1), "ops": ops,
                 "rss_mb": round(rss_mb(server.pid), 1), "connections": db[0], "mb": round(float(db[1] or 0) / 1e6, 1),
                 "dead_rows": int(db[2] or 0), "live_rows": int(db[3] or 0),
                 "p50_ms": round(statistics.median(lat) * 1000, 1) if lat else None,
                 "p95_ms": round(statistics.quantiles(lat, n=20)[18] * 1000, 1) if len(lat) > 20 else None,
                 "errors": len(errors), "first_error": errors[0] if errors else None}
            samples.append(s)
            print(json.dumps(s), flush=True)
    finally:
        load.stop.set()
        for t in threads:
            t.join(timeout=30)
        server.terminate()
        server.wait(timeout=30)
        admin.close()
        server_log.seek(0)
        lines = server_log.read().decode(errors="replace").splitlines()
        print(f"the server logged {len(lines)} lines; the last 20:", *lines[-20:], sep="\n", flush=True)
    first, last = samples[0], samples[-1]
    summary = {"minutes": args.minutes, "workers": args.workers, "total_ops": last["ops"],
               "errors": sum(s["errors"] for s in samples),
               "rss_mb": [first["rss_mb"], last["rss_mb"]], "connections": [first["connections"], last["connections"]],
               "p95_ms": [first["p95_ms"], last["p95_ms"]], "live_rows": last["live_rows"], "samples": samples}
    Path(args.out).write_text(json.dumps(summary, indent=2))
    print(json.dumps({k: v for k, v in summary.items() if k != "samples"}))


if __name__ == "__main__":
    main()
