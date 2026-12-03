"""The sealed write path's cost with a separate key store (roadmap M5-58's measurement plan).

    python -m bench.crypto_writes [--dsn DSN] [--writes 500] [--batch 1000] [--batches 5] [--runs 3]
                                  [--out bench/results-crypto-writes.json]

Three workloads, each `--runs` times on a fresh schema and key store (a database `receipt_bench_keys` made beside
the ledger's, dropped after):
- `new_subject`: `put_source` with a new data subject per write (every write mints a key);
- `same_subject`: `put_source` about one subject throughout (every write after the first finds the key alive);
- `derive_many`: one source, then `derive_many` of `--batch` chunks each about a new subject, `--batches` calls.
Reports p50 and p99 per write (per call for `derive_many`) in milliseconds, per run and over the runs' medians, and
(`--count`, one more run, untimed) the statements each workload sends per write, to the ledger and the key store.
Run it on the code before and after a change, on the same machine, and compare. It needs Enterprise's code
(`receiptdb_ee`) but no licence: it attaches crypto-shredding directly, as a development bench only.
"""

import argparse
import json
import statistics
import time
import uuid

import psycopg
from psycopg.conninfo import make_conninfo

from receiptdb import Ledger, config

SCHEMA = "receipt_bench_crypto_writes"
KEYS_DB = "receipt_bench_keys"
BASE = {"trust": "verified", "license": "internal"}


class _AnyLicence:
    def require(self, feature: str) -> None:  # a development bench: no licence check
        return None


def _pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def _fresh(dsn: str):
    from receiptdb_ee import crypto
    admin = psycopg.connect(dsn, autocommit=True)
    admin.execute(f"DROP DATABASE IF EXISTS {KEYS_DB} WITH (FORCE)")
    admin.execute(f"CREATE DATABASE {KEYS_DB}")
    admin.close()
    ks = crypto.KeyStore(make_conninfo(dsn, dbname=KEYS_DB))
    led = Ledger.connect(dsn, SCHEMA)
    led.init_schema(reset=True)
    crypto.enable(led, master_key=b"b" * 32, license=_AnyLicence(), keystore=ks, seal_vectors=False)
    for memo in ("_RECORDED", "_SHARED_KEYS", "_BEHIND"):  # a new process
        getattr(crypto, memo, {}).clear()
    return led, ks


class _Counter:
    """Statements sent through psycopg's `Cursor.execute` (which `Connection.execute` calls), by the database they went
    to. COPY isn't counted."""

    def __init__(self):
        self.n: dict[str, int] = {}
        self._patched = []

    def __enter__(self):
        import psycopg as pg
        for cls in (pg.Cursor,):
            real = cls.execute

            def counted(this, *a, _real=real, **k):
                db = this.connection.info.dbname
                self.n[db] = self.n.get(db, 0) + 1
                return _real(this, *a, **k)
            self._patched.append((cls, real))
            cls.execute = counted
        return self

    def __exit__(self, *exc):
        for cls, real in self._patched:
            cls.execute = real


def count_once(dsn: str, writes: int, batch: int) -> dict:
    """Statements per write for each workload, by database (`ledger`: the ledger's; `keys`: the key store's)."""
    led, ks = _fresh(dsn)
    out = {}
    try:
        tag = uuid.uuid4().hex[:8]
        for name, subject in (("new_subject", None), ("same_subject", f"person:same-{tag}@example.com")):
            for i in range(3):  # warm: the same subject's key found and remembered
                led.put_source(f"warm {i}", f"warm://{name}/{tag}/{i}",
                               {**BASE, "subjects": [subject or f"person:warm-{tag}-{i}@example.com"]})
            with _Counter() as c:
                for i in range(writes):
                    who = subject or f"person:{name}-{tag}-{i}@example.com"
                    led.put_source(f"{name} ticket {i}", f"ticket://{name}/{tag}/{i}", {**BASE, "subjects": [who]})
            out[name] = {("keys" if db == KEYS_DB else "ledger"): round(n / writes, 2) for db, n in c.n.items()}
        src = led.put_source("the batch's source", f"doc://{tag}", BASE)
        items = [{"kind": "chunk", "payload": f"chunk {i}", "inputs": [src], "transform": "split@count",
                  "labels": {"subjects": [f"person:count-{tag}-{i}@example.com"]}} for i in range(batch)]
        with _Counter() as c:
            led.derive_many(items)
        out["derive_many"] = {("keys" if db == KEYS_DB else "ledger"): n for db, n in c.n.items()}
    finally:
        led.close()
        ks.close()
    return out


def run_once(dsn: str, writes: int, batch: int, batches: int) -> dict:
    out = {}
    led, ks = _fresh(dsn)
    try:
        tag = uuid.uuid4().hex[:8]
        for name, subject in (("new_subject", None), ("same_subject", f"person:same-{tag}@example.com")):
            times = []
            for i in range(writes):
                who = subject or f"person:{name}-{tag}-{i}@example.com"
                t = time.perf_counter()
                led.put_source(f"{name} ticket {i}", f"ticket://{name}/{tag}/{i}", {**BASE, "subjects": [who]})
                times.append((time.perf_counter() - t) * 1000)
            warm = times[10:] if len(times) > 20 else times  # the first writes warm the connection and caches
            out[name] = {"p50_ms": _pct(warm, 50), "p99_ms": _pct(warm, 99), "n": len(warm)}
        src = led.put_source("the batch's source", f"doc://{tag}", BASE)
        times = []
        for b in range(batches):
            items = [{"kind": "chunk", "payload": f"chunk {b}-{i}", "inputs": [src], "transform": f"split@{b}",
                      "labels": {"subjects": [f"person:batch-{tag}-{b}-{i}@example.com"]}} for i in range(batch)]
            t = time.perf_counter()
            led.derive_many(items)
            times.append((time.perf_counter() - t) * 1000)
        out["derive_many"] = {"p50_ms": _pct(times, 50), "p99_ms": _pct(times, 99), "n": len(times),
                              "items_per_call": batch}
    finally:
        led.close()
        ks.close()
        admin = psycopg.connect(dsn, autocommit=True)
        admin.execute(f"DROP DATABASE IF EXISTS {KEYS_DB} WITH (FORCE)")
        admin.close()
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dsn", default=None, help="the ledger's database (default: $RECEIPTDB_DSN)")
    ap.add_argument("--writes", type=int, default=500)
    ap.add_argument("--batch", type=int, default=1000)
    ap.add_argument("--batches", type=int, default=5)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--out", default=None)
    ap.add_argument("--count", action="store_true", help="also count the statements per write (one untimed run)")
    args = ap.parse_args()
    dsn = args.dsn or config.conninfo("RECEIPTDB_DSN")
    runs = [run_once(dsn, args.writes, args.batch, args.batches) for _ in range(args.runs)]
    summary = {w: {k: round(statistics.median(r[w][k] for r in runs), 3) for k in ("p50_ms", "p99_ms")}
               for w in runs[0]}
    result = {"runs": runs, "median_of_runs": summary}
    if args.count:
        result["statements_per_write"] = count_once(dsn, 100, args.batch)
    print(json.dumps(result, indent=2))
    if args.out:
        with open(args.out, "w") as f:
            json.dump(result, f, indent=2)


if __name__ == "__main__":
    main()
