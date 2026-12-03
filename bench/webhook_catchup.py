"""Webhook catch-up: a new endpoint replays a large change feed from its start (the laptop figure of 2026-09-28,
re-measured on servers; the quadratic cursor it found was fixed in 6d6f81a2).

    python -m bench.webhook_catchup [--events 1000000] [--lifecycle-every 10] [--batch 100] [--mock]
                                    [--timeout 3600] [--out bench/results-webhook-catchup.json]

Loads `events` events into the log of its own schema, every `lifecycle-every`-th one a lifecycle operation (retract,
supersede, quarantine, relabel in turn, with `detail` shaped as a real retract writes it: the URI and its hash, the
reason and its hash, the counts, the affected answers' IDs) and the rest `derive` events of chunks (the feed's
`ops=None` page reads them all; the deliverer sends only lifecycle operations, LIFECYCLE_OPS). By default 1,000,000
events of which 100,000 lifecycle events: the laptop's shape. The load is one INSERT ... SELECT over
generate_series (one transaction, so feed order is ID order), then the feed stamped once (ADR-0017), VACUUM ANALYZE
and a CHECKPOINT where the role may run one; none of that is timed as the catch-up.

Then an endpoint whose cursor is at the feed's start (as RECEIPTDB_WEBHOOK_FROM=start sets it) is delivered by a
`webhooks.Scheduler` with one worker to a receiver that answers 204 at once: a ThreadingHTTPServer on 127.0.0.1 in
this process (the app machine), through the production HttpSender (signed Standard Webhooks POSTs over HTTP/1.1
keep-alive); `--mock` uses an httpx.MockTransport instead (no sockets, as bench/erasure.py does). Timed from the
scheduler's start to the cursor reaching the last event. Reports the time, events/s over the whole feed and over
the lifecycle events sent, rounds (POSTs) and bytes, and whether every lifecycle event arrived exactly once, in
order (`exact`: the IDs received equal the IDs expected, no duplicates). Writes `--out` (JSON) with the
environment. A catch-up cut off by `--timeout`, or one that isn't exact, has no rates (null) and exits 1 after
writing, so its run-all step is marked failed. No Enterprise feature is used.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg

from receiptdb import Ledger, config, webhooks
from receiptdb.ledger import LIFECYCLE_OPS

from .harness import preflight, run_lock

SCHEMA = "receipt_bench_webhook_catchup"
OUT = Path(__file__).parent / "results-webhook-catchup.json"
CYCLE = ("retract", "supersede", "quarantine", "relabel")  # the lifecycle ops the load writes, in turn


def load(led: Ledger, events: int, every: int) -> dict:
    """The event log: `events` rows, every `every`-th a lifecycle op. IDs are 64-hex like record IDs."""
    hexid = "md5(({0})::text) || md5(({0} + 7)::text)"
    led.conn.execute(
        f"""INSERT INTO events (op, record_id, detail, at)
            SELECT CASE WHEN mod(g, %(every)s) = 0 THEN (%(cycle)s::text[])[1 + mod(g / %(every)s, %(n)s)] ELSE 'derive' END,
                   CASE WHEN mod(g, %(every)s) = 0 THEN NULL ELSE {hexid.format('g')} END,
                   CASE WHEN mod(g, %(every)s) = 0 THEN jsonb_build_object(
                            'uri', 'wiki://docs/' || g, 'uri_h', 'sha256:' || {hexid.format("0 - g")},
                            'reason', 'source withdrawn', 'reason_h', 'sha256:' || {hexid.format('g * 3')},
                            'count', 23, 'passes', 1, 'by_kind', jsonb_build_object('source', 1, 'chunk', 20, 'answer', 2),
                            'answers', jsonb_build_array({hexid.format('g * 5')}, {hexid.format('g * 11')}))
                        ELSE jsonb_build_object('kind', 'chunk', 'transform', 'split@1',
                                                'inputs', jsonb_build_array({hexid.format('g / 20')})) END,
                   now() - interval '30 days' + g * interval '2 seconds'
            FROM generate_series(1, %(events)s) g""",
        {"every": every, "cycle": list(CYCLE), "n": len(CYCLE), "events": events})
    led.events(ops=None, limit=1)  # stamps every position (ADR-0017)
    led.conn.execute("VACUUM ANALYZE events")
    try:
        led.conn.execute("CHECKPOINT")
        checkpoint = True
    except psycopg.Error:  # not superuser nor pg_checkpoint: the load's writes may still be flushing
        checkpoint = False
    row = led.conn.execute("""SELECT count(*) AS n, count(*) FILTER (WHERE op = ANY(%s)) AS lifecycle,
                                     max(id) AS last, pg_total_relation_size('events') AS bytes FROM events""",
                           (list(LIFECYCLE_OPS),)).fetchone()
    return {"events": row["n"], "lifecycle": row["lifecycle"], "last_id": row["last"], "table_bytes": row["bytes"],
            "checkpoint": checkpoint}


class Receiver:
    """Counts what arrives: the events' IDs in arrival order, POSTs, bytes. Answers 204 at once."""

    def __init__(self):
        self.ids: list[int] = []
        self.posts = 0
        self.bytes = 0
        self.last_at = 0.0
        self.lock = threading.Lock()

    def take(self, body: bytes) -> None:
        ids = [e["id"] for e in json.loads(body)["events"]]
        with self.lock:
            self.ids += ids
            self.posts += 1
            self.bytes += len(body)
            self.last_at = time.perf_counter()

    def serve(self) -> ThreadingHTTPServer:
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"  # keep-alive, as a production receiver would

            def do_POST(self):  # noqa: N802 - http.server's name
                receiver.take(self.rfile.read(int(self.headers.get("content-length") or 0)))
                self.send_response(204)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, *args):  # quiet
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server


def catch_up(dsn: str, led: Ledger, last_id: int, batch: int, mock: bool, timeout: float) -> tuple[dict, Receiver]:
    import httpx

    rec = Receiver()
    server = None
    if mock:
        def handle(request):
            rec.take(request.content)
            return httpx.Response(204)
        client = httpx.Client(transport=httpx.MockTransport(handle))
        url = "http://receiver.test/"
    else:
        server = rec.serve()
        client = httpx.Client(timeout=webhooks.HTTP_TIMEOUT, follow_redirects=False)
        url = f"http://127.0.0.1:{server.server_address[1]}/"
    webhooks.start_cursor(led, from_start=True, replace=True)  # RECEIPTDB_WEBHOOK_FROM=start
    target = webhooks.Target(url, (webhooks.new_secret(),))  # ops: every lifecycle operation, the default
    hook = webhooks.Webhook(SCHEMA, target, client=client, batch=batch)
    deliverer = webhooks.Scheduler(dsn, [lambda connect: [hook]], workers=1)
    t0 = time.perf_counter()
    deliverer.start()
    deadline, cursor = t0 + timeout, 0
    while time.perf_counter() < deadline:
        time.sleep(0.05)
        cursor = int(led.conn.execute("SELECT value FROM settings WHERE key = %s",
                                      (webhooks.CURSOR_KEY,)).fetchone()["value"])
        if cursor >= last_id:
            break
    done = time.perf_counter()
    deliverer.stop()
    client.close()
    if server is not None:
        server.shutdown()
    return {"seconds": round(done - t0, 2), "last_delivery_s": round(rec.last_at - t0, 2) if rec.last_at else None,
            "cursor": cursor, "finished": cursor >= last_id, "posts": rec.posts, "bytes": rec.bytes}, rec


def settings(led: Ledger) -> dict:
    """The server settings these timings lean on (run-all's default pass has `jit` on, its tuned pass off)."""
    return {r["name"]: r["setting"] for r in led.conn.execute(
        "SELECT name, setting FROM pg_settings WHERE name = ANY(%s)",
        (["jit", "shared_buffers", "work_mem", "synchronous_commit", "max_parallel_workers_per_gather"],))}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=1_000_000)
    ap.add_argument("--lifecycle-every", type=int, default=10, help="one event in this many is a lifecycle event")
    ap.add_argument("--batch", type=int, default=100, help="events per page (the endpoint's default)")
    ap.add_argument("--mock", action="store_true", help="an httpx.MockTransport receiver instead of a local HTTP server")
    ap.add_argument("--timeout", type=float, default=3600.0, help="seconds the catch-up may take before it is cut off")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    with run_lock():
        env = preflight()
        dsn = os.environ.get("RECEIPTDB_DIRECT_DSN") or config.get("RECEIPTDB_DSN")  # advisory locks: a direct session
        led = Ledger.connect(dsn, SCHEMA)
        led.init_schema(reset=True)
        t = time.perf_counter()
        corpus = load(led, args.events, args.lifecycle_every)
        corpus["load_s"] = round(time.perf_counter() - t, 1)
        corpus["how"] = "one INSERT ... SELECT generate_series, feed stamped once, VACUUM ANALYZE"
        print(json.dumps({"corpus": corpus}), flush=True)
        expected = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE op = ANY(%s) ORDER BY feed_seq",
                                                      (list(LIFECYCLE_OPS),))]
        run, rec = catch_up(dsn, led, corpus["last_id"], args.batch, args.mock, args.timeout)
        s = max(run["seconds"], 1e-9)
        ok = run["finished"] and rec.ids == expected  # a rate only of a catch-up that reached the end, exactly
        out = {
            "corpus": corpus, "batch": args.batch, "receiver": "mock transport" if args.mock else "local HTTP server",
            "catch_up": {**run, "events_per_s": round(corpus["events"] / s) if ok else None,
                         "lifecycle_per_s": round(len(rec.ids) / s) if ok else None},
            "delivered": {"expected": len(expected), "received": len(rec.ids), "distinct": len(set(rec.ids)),
                          "exact": rec.ids == expected},
            "environment": {**env, "cpus": os.cpu_count(), "platform": platform.platform(),
                            "python": platform.python_version(), **settings(led)},
        }
        led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
        led.close()
    print(json.dumps(out, indent=2, default=str))
    Path(args.out).write_text(json.dumps(out, indent=2, default=str))
    if not ok:
        sys.exit("the catch-up " + ("delivered other than every lifecycle event once, in order" if run["finished"]
                                    else f"didn't reach the feed's end in {args.timeout:g} s"))


if __name__ == "__main__":
    main()
