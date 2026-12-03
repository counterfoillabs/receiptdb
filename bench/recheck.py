"""The live recheck at the source's added latency (roadmap M4-03, ADR-0031 point 4), against a mocked source. Usage:
    python -m bench.recheck [--searches 200] [--out bench/results-recheck.json]
Needs ReceiptDB Enterprise installed (`make install-ee`) and Postgres (`make up`); it issues itself a throwaway
licence, as the Enterprise tests do, so no real key is involved.

A ledger of 3,200 documents synced from one SharePoint connector: eighty users, forty documents each readable by that
user alone. The API server in process (a TestClient: no network between the client and the server, so what is measured
is the server's own time). The source is mocked in the recheck's own transport: each document read is two Graph
requests (the item, its permissions), each answered after half the stated latency: 50 ms or 200 ms one after the
other, about half that sent at once, as the recheck sends them. Vector searches with k = 10: each reads 2k hits and rechecks the top k's documents, the rest only if
some drop (none do here).

Each row times `--searches` searches with the connector's recheck off, then `always`, and reports p50 and p95 of each
and of the time the recheck added (each answered search's time with it, less the median without), the source reads
per search, the searches that came back with fewer than k hits (`short`), and those that answered 503 because the
recheck was at capacity (decision 42: never fewer results instead). The rows: each
latency, the cache cold (`RECEIPTDB_RECHECK_CACHE_SECONDS=0`) and warm (10 s), one search at a time, twenty at once over
the same documents (`shared`: concurrent reads of one document are one read) and twenty at once each over its own
(`distinct`, the worst case); and three cold, over distinct documents, forty searches at once (Starlette runs forty
handlers at a time): at 200 ms behind the default request gate (`RECEIPTDB_POOL_SIZE` 10) and behind one as wide as
the load (40), and at 400 ms behind the wide one, past what the recheck's 32 slots (`RECEIPTDB_RECHECK_CONCURRENCY`)
serve in the deadline. Writes
bench/results-recheck.json. M4-04's pass 2 measures it against Graph and Drive.
"""

import argparse
import json
import os
import statistics
import threading
import time
from datetime import date
from pathlib import Path

from bench.harness import licensed

SCHEMA = "receipt_bench_recheck"
OUT = Path(__file__).parent / "results-recheck.json"
USERS, PER_USER = 80, 40


def user(u: int) -> str:
    return f"user:u{u}@acme.com"


def seed(led, emb) -> None:
    """The documents as a SharePoint sync leaves them: sources with their readers, a chunk each, its embedding, the
    sync state that maps each URI to its remote ID, and the connector's row."""
    from receiptdb_ee.schema import apply
    led.init_schema(reset=True)
    apply(led.conn, "connectors")
    for u in range(USERS):
        readers = [user(u)]
        for n in range(PER_USER):
            iid, text = f"i{u}x{n}", f"Budget note {n} for the platform team, quarter {n % 4 + 1}."
            uri = f"https://acme.sharepoint.com/{iid}.md"
            src = led.put_source(text, uri, {"trust": "medium", "license": "internal", "readers": readers})
            led.embed(led.derive("chunk", text, [src], "bench@1"), emb)
            led.conn.execute("""INSERT INTO ee_sync_state (connector, remote_id, uri, version, readers, source_id)
                                VALUES ('sp', %s, %s, 'v1', %s, %s)""", (iid, uri, json.dumps(readers), src))
    led.conn.execute("""INSERT INTO ee_sync_status (connector, interval_seconds, started_at, finished_at, outcome,
                                                    succeeded_at) VALUES ('sp', 60, now(), now(), 'ok', now())""")
    led.conn.execute("""INSERT INTO ee_connectors (connector, type, spec, feed, recheck)
                        VALUES ('sp', 'sharepoint', '{"drive_id": "d1", "folder_id": "root", "extracted": []}', true, 'off')""")


def source(delay: float, reads: list):
    """A Graph drive answering an item and its permissions, each after `delay` seconds; `reads` counts documents."""
    import httpx

    def handler(request):
        time.sleep(delay)
        iid = request.url.path.split("/")[5]  # /v1.0/drives/d1/items/<id>[/permissions]
        if request.url.path.endswith("/permissions"):
            reads.append(iid)
            owner = iid[1:].split("x")[0]
            return httpx.Response(200, json={"value": [{"grantedToV2": {"user": {"email": f"u{owner}@acme.com"}}}]})
        return httpx.Response(200, json={"id": iid, "name": f"{iid}.md", "file": {}, "cTag": "c1",
                                         "webUrl": f"https://acme.sharepoint.com/{iid}.md",
                                         "parentReference": {"id": "root"}})
    return httpx.MockTransport(handler)


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def timed(client, emb, searches: int, concurrent: int, distinct: bool) -> tuple[list[float], int, int]:
    """Each answered search's time, how many came back with fewer than k hits, and how many answered 503 (the
    recheck at capacity, decision 42). Worker w searches as user w (`distinct`: its own documents) or all as user 0
    (the same documents)."""
    vector = emb.embed("budget note platform team quarter")
    out: list[float] = []
    short, busy = [0], [0]
    lock = threading.Lock()

    def worker(w: int, n: int):
        body = {"vector": vector, "model": emb.model, "k": 10, "policy": {"principals": [user(w if distinct else 0)]}}
        for _ in range(n):
            t = time.perf_counter()
            r = client.post("/v1/search", headers={"Authorization": "Bearer bench"}, json=body)
            took = time.perf_counter() - t
            assert r.status_code in (200, 503), r.text
            with lock:
                if r.status_code == 503:
                    busy[0] += 1
                    continue
                out.append(took)
                short[0] += len(r.json()["hits"]) < 10
    threads = [threading.Thread(target=worker, args=(w % USERS, searches // concurrent)) for w in range(concurrent)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out, short[0], busy[0]


ROWS = [(latency, cache, concurrent, distinct, None)
        for latency in (0.05, 0.2) for cache in ("cold", "warm")
        for concurrent, distinct in ((1, False), (20, False), (20, True))] + \
       [(0.2, "cold", 40, True, None), (0.2, "cold", 40, True, 40),  # the gate: the default, then as wide as the load
        (0.4, "cold", 40, True, 40)]  # a slower source: past the recheck's capacity, 503s, never fewer results


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--searches", type=int, default=200)
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    licensed("connectors")
    os.environ["GRAPH_ACCESS_TOKEN"] = "bench"
    os.environ.setdefault("RECEIPTDB_LOG_LEVEL", "warning")
    from fastapi.testclient import TestClient

    from receiptdb import HashEmbedder, Ledger
    from receiptdb.server import create_app

    emb = HashEmbedder()
    led = Ledger.connect(schema=SCHEMA)
    seed(led, emb)
    results = []
    try:
        for latency, cache, concurrent, distinct, pool in ROWS:
            os.environ["RECEIPTDB_RECHECK_CACHE_SECONDS"] = "0" if cache == "cold" else "10"
            os.environ["RECEIPTDB_POOL_SIZE"] = str(pool or 10)
            reads: list[str] = []
            app = create_app(schema=SCHEMA, api_key="bench", embedder=emb)
            with TestClient(app) as client:
                app.state.recheck.transport = lambda schema, name, kind, d=latency / 2: source(d, reads)
                led.conn.execute("UPDATE ee_connectors SET recheck = 'off'")
                app.state.recheck.forget()
                timed(client, emb, 20, 1, False)  # warm the pool
                off, _, _ = timed(client, emb, args.searches, concurrent, distinct)
                led.conn.execute("UPDATE ee_connectors SET recheck = 'always'")
                app.state.recheck.forget()
                timed(client, emb, concurrent, concurrent, distinct)  # the checker built; a warm cache's first reads
                reads.clear()
                on, short, busy = timed(client, emb, args.searches, concurrent, distinct)
            base = statistics.median(off)
            added = [t - base for t in on]
            row = {"source_seconds": latency, "cache": cache, "concurrent": concurrent,
                   "documents": "distinct" if distinct else "shared", "pool_size": pool or 10, "k": 10,
                   "searches": len(on), "off_p50": pct(off, .5), "off_p95": pct(off, .95),
                   "on_p50": pct(on, .5), "on_p95": pct(on, .95), "added_p50": pct(added, .5),
                   "added_p95": pct(added, .95), "reads_per_search": len(reads) / (len(on) + busy), "short": short,
                   "overloaded_503": busy}
            results.append(row)
            print(f"source {latency * 1000:3.0f} ms, {cache:4}, {concurrent:2} at once, {row['documents']:8}, gate "
                  f"{row['pool_size']:2}: added p50 {row['added_p50'] * 1000:7.1f} ms, p95 {row['added_p95'] * 1000:7.1f} ms; "
                  f"{row['reads_per_search']:5.2f} reads a search; {short} short of k; {busy} answered 503", flush=True)
    finally:
        led.close()
    from receiptdb import __version__
    Path(args.out).write_text(json.dumps({"version": __version__, "date": date.today().isoformat(),
                                          "results": results}, indent=2) + "\n")
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
