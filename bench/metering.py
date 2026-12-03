"""Per-tenant usage metering: one tenant's metered requests per second, with metering on and off, and whether the
counts are exact (docs/enterprise/tenants.md, "Usage metering and quotas", "Cost").

    python -m bench.metering [--threads 1 4 16 32] [--seconds 30] [--warmup 3] [--rounds 1] [--api-workers 1]
                             [--client-processes 4] [--pool-size 32] [--arms counter api]
                             [--out bench/results-metering.json]

Every request made with a tenant's key runs one statement on the tenant's daily counter rows
(`receiptdb_ee.metering.Meter`): the request total and the scope's counter are upserted, so one tenant's concurrent
requests queue on those rows. The figure this replaces ("about 2,900 metered requests per second, 16 threads, one
tenant", a laptop with Docker Postgres, 2026-09-28) has no committed run, and the meter has changed since (AE-2). Two
arms, each at every `--threads` count, for one tenant:

- `counter`: the meter itself. `--threads` threads, each on a connection of a shared pool, call the server's `Meter`
  in a loop with the tenant's key (read scope, no quotas set), as the server's authenticator does for each request:
  the ceiling of the row-serialised counter alone, with nothing else of a request around it.
- `api`: the API end to end. A server (uvicorn, `--api-workers` processes, in a subprocess on this machine, with
  RECEIPTDB_POOL_SIZE and RECEIPTDB_TENANT_SHARE set to `--pool-size` so one tenant may use every slot) answers
  GET /v1/whoami (read scope, no further database work) to `--threads` keep-alive connections spread over
  `--client-processes` processes. Twice: licensed without `metering` (off) and with it (on), alternating order over
  `--rounds`, so the difference is the meter's cost per request.

Exact counts: each measurement reads the tenant's counters before and after; the `requests` total must grow by exactly
the requests served (every 200, warmup included), and the scope's counter (`read_requests`) with it, with no
`rejected_requests`. A measurement counts completions after `--warmup` seconds for its rate. The run uses a control
schema and tenant prefix of its own (RECEIPTDB_CONTROL_SCHEMA, RECEIPTDB_TENANT_SCHEMA_PREFIX), dropped at the end,
and a throwaway licence (`bench.harness.licensed`). The database is RECEIPTDB_DSN's (bench/run-all.sh sets it).
Writes `--out` (JSON), with the machine's CPU count, the server's settings and the database's.
"""

from __future__ import annotations

import argparse
import http.client
import json
import multiprocessing as mp
import os
import platform
import secrets
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
OUT = Path(__file__).parent / "results-metering.json"
CONTROL = "receipt_bench_meter_control"
PREFIX = "receipt_bench_meter_t_"
DEFAULT = "receipt_bench_meter_default"
TENANT = "acme"
PATH = "/v1/whoami"
# Ours, before receiptdb_ee.control reads them at import: never the deployment's control plane or tenants.
os.environ["RECEIPTDB_CONTROL_SCHEMA"] = CONTROL
os.environ["RECEIPTDB_TENANT_SCHEMA_PREFIX"] = PREFIX


def _app():
    """The server's app factory (uvicorn --factory, in each worker): the parent's throwaway public key, never the real
    one."""
    import receiptdb_ee.license as lic
    lic.PUBLIC_KEY_B64 = os.environ["BENCH_LICENSE_PUBLIC_KEY"]
    from receiptdb.server import create_app
    return create_app(schema=DEFAULT, api_key=os.environ["BENCH_ADMIN_KEY"])


def _dsn() -> str:
    from receiptdb.ledger import DEFAULT_DSN
    return os.environ.get("RECEIPTDB_DIRECT_DSN") or os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)


def _address(dsn: str) -> str:
    """Where `dsn` points, for the results: host, port and database, never the user or the password (a keyword DSN,
    or a URL with the password among its parameters, has no "@" before which they would all sit)."""
    from psycopg.conninfo import conninfo_to_dict
    d = conninfo_to_dict(dsn)
    return f"{d.get('host') or 'local'}:{d.get('port') or 5432}/{d.get('dbname') or ''}"


def counters(conn) -> dict:
    from receiptdb_ee.control import ctl
    rows = conn.execute(ctl("SELECT metric, sum(count)::bigint AS n FROM receipt_control.usage_daily "
                            "WHERE tenant = %s GROUP BY metric"), (TENANT,)).fetchall()
    return {r["metric"]: r["n"] for r in rows}


def exact(before: dict, after: dict, served: int) -> dict:
    grew = {m: after.get(m, 0) - before.get(m, 0) for m in ("requests", "read_requests", "rejected_requests")}
    return {"served": served, "counted": grew["requests"], "read_counted": grew["read_requests"],
            "rejected_counted": grew["rejected_requests"],
            "exact": grew["requests"] == served and grew["read_requests"] == served and grew["rejected_requests"] == 0}


def _pct(lat: list[float], p: float) -> float | None:
    return round(1000 * lat[min(len(lat) - 1, int(p * len(lat)))], 3) if lat else None


def counter(conn, threads: int, seconds: float, warmup: float) -> dict:
    """`threads` threads calling the server's Meter for the tenant's read requests, each on a pooled connection."""
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool

    from receiptdb_ee import metering
    from receiptdb_ee.control import tenant_schema
    pool = ConnectionPool(_dsn(), min_size=threads, max_size=threads, open=True,
                          kwargs={"autocommit": True, "row_factory": dict_row})
    pool.wait()
    meter = metering.Meter(lambda request: pool)
    key = SimpleNamespace(tenant=TENANT, schema=tenant_schema(TENANT))
    before = counters(conn)
    start = time.perf_counter()
    begin, stop = start + warmup, start + warmup + seconds
    calls, lats, errors = [0] * threads, [[] for _ in range(threads)], []

    def loop(i: int) -> None:
        request = SimpleNamespace(state=SimpleNamespace())
        while (t := time.perf_counter()) < stop:
            try:
                meter(request, key, "read")
            except Exception as e:  # noqa: BLE001 - counted; the run goes on
                errors.append(f"{type(e).__name__}: {e}")
                continue
            calls[i] += 1
            if t >= begin:
                lats[i].append(time.perf_counter() - t)
    ts = [threading.Thread(target=loop, args=(i,)) for i in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    pool.close()
    lat = sorted(x for li in lats for x in li)
    return {"threads": threads, "per_second": round(len(lat) / seconds, 1), "p50_ms": _pct(lat, 0.5),
            "p99_ms": _pct(lat, 0.99), "errors": len(errors), "first_errors": errors[:3],
            **exact(before, counters(conn), sum(calls))}


def _client(port: int, key: str, threads: int, start: float, warmup: float, seconds: float, out) -> None:
    """One load process: `threads` keep-alive connections, each sending GET /v1/whoami as soon as answered."""
    lock = threading.Lock()
    res = {"ok": 0, "codes": {}, "lat": [], "errors": []}

    def loop() -> None:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        ok, codes, lat, errors = 0, {}, [], []
        while time.time() < start:
            time.sleep(0.001)
        begin = time.perf_counter() + warmup
        stop = begin + seconds
        while (t := time.perf_counter()) < stop:
            try:
                conn.request("GET", PATH, headers={"Authorization": f"Bearer {key}"})
                r = conn.getresponse()
                r.read()
            except Exception as e:  # noqa: BLE001
                errors.append(f"{type(e).__name__}: {e}")
                conn.close()
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
                continue
            if r.status == 200:
                ok += 1
                if t >= begin:
                    lat.append(time.perf_counter() - t)
            else:
                codes[r.status] = codes.get(r.status, 0) + 1
        conn.close()
        with lock:
            res["ok"] += ok
            res["lat"] += lat
            res["errors"] += errors
            for c, n in codes.items():
                res["codes"][c] = res["codes"].get(c, 0) + n
    ts = [threading.Thread(target=loop) for _ in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    out.put(res)


def api(conn, port: int, key: str, threads: int, processes: int, seconds: float, warmup: float, metered: bool) -> dict:
    processes = max(1, min(processes, threads))
    q = mp.get_context("spawn").Queue()
    start = time.time() + 2.0  # every process's connections start together
    before = counters(conn)
    ps = [mp.get_context("spawn").Process(target=_client, args=(port, key, n, start, warmup, seconds, q))
          for n in (threads // processes + (1 if i < threads % processes else 0) for i in range(processes))]
    for p in ps:
        p.start()
    parts = [q.get(timeout=warmup + seconds + 120) for _ in ps]
    for p in ps:
        p.join()
    time.sleep(0.2)  # the last responses' counters are committed before their responses; nothing is in flight
    lat = sorted(x for r in parts for x in r["lat"])
    codes: dict = {}
    for r in parts:
        for c, n in r["codes"].items():
            codes[str(c)] = codes.get(str(c), 0) + n
    errors = [e for r in parts for e in r["errors"]]
    out = {"threads": threads, "client_processes": processes, "per_second": round(len(lat) / seconds, 1),
           "p50_ms": _pct(lat, 0.5), "p99_ms": _pct(lat, 0.99), "other_statuses": codes, "errors": len(errors),
           "first_errors": errors[:3]}
    served = sum(r["ok"] for r in parts)
    after = counters(conn)
    if metered:
        out.update(exact(before, after, served))
    else:
        out.update({"served": served, "counted": after.get("requests", 0) - before.get("requests", 0)})  # 0: not metered
    return out


class Server:
    """The API in a subprocess (uvicorn, `workers` processes), licensed for `features` with a throwaway key."""

    def __init__(self, features: tuple[str, ...], port: int, workers: int, pool_size: int, admin: str):
        from bench.harness import licensed, track_pid
        import receiptdb_ee.license as lic
        licensed(*features)
        self.env = {**os.environ, "BENCH_LICENSE_PUBLIC_KEY": lic.PUBLIC_KEY_B64, "BENCH_ADMIN_KEY": admin,
                    "RECEIPTDB_POOL_SIZE": str(pool_size), "RECEIPTDB_TENANT_SHARE": str(pool_size),
                    "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "ee"), os.environ.get("PYTHONPATH", "")])}
        self.port, self.workers, self.features = port, workers, features
        self._track = track_pid

    def __enter__(self):
        import httpx
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", self.port)) == 0:
                raise RuntimeError(f"port {self.port} is taken")
        # Its log (the access log: a line a request) to a file of its own, not the step's log; its tail is kept.
        self.log = tempfile.NamedTemporaryFile("w+", prefix="bench-metering-server-", suffix=".log", delete=False)
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "bench.metering:_app", "--factory", "--host", "127.0.0.1",
             "--port", str(self.port), "--workers", str(self.workers), "--log-level", "warning", "--no-access-log"],
            env=self.env, cwd=ROOT, stdout=self.log, stderr=subprocess.STDOUT)
        self.tracked = self._track(self.proc.pid, "bench.metering server")
        self.tracked.__enter__()
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"the server exited ({self.proc.returncode}): {self.tail()}")
            try:
                if httpx.get(f"http://127.0.0.1:{self.port}/health", timeout=2).status_code == 200:
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError("the server didn't answer /health in 120 s")

    def alive(self) -> None:
        if self.proc.poll() is not None:
            raise RuntimeError(f"the server exited during the measurement ({self.proc.returncode}): {self.tail()}")

    def tail(self, lines: int = 30) -> str:
        with open(self.log.name, errors="replace") as f:
            return "".join(f.readlines()[-lines:])

    def __exit__(self, *exc):
        self.proc.terminate()
        try:
            self.proc.wait(30)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.tracked.__exit__(None, None, None)
        self.log.close()
        os.unlink(self.log.name)


def drop(conn) -> None:
    from receiptdb_ee.control import tenant_schema
    conn.execute(f"DROP SCHEMA IF EXISTS {CONTROL}, {tenant_schema(TENANT)}, {DEFAULT} CASCADE")


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--threads", type=int, nargs="+", default=[16], help="concurrent requests for the one tenant")
    ap.add_argument("--seconds", type=float, default=30, help="measured seconds per measurement (after --warmup)")
    ap.add_argument("--warmup", type=float, default=3)
    ap.add_argument("--rounds", type=int, default=1, help="api: off and on this many times, alternating their order")
    ap.add_argument("--arms", nargs="+", default=["counter", "api"], choices=["counter", "api"])
    ap.add_argument("--api-workers", type=int, default=1, help="uvicorn processes")
    ap.add_argument("--client-processes", type=int, default=4, help="load processes the connections are spread over")
    ap.add_argument("--pool-size", type=int, default=32, help="RECEIPTDB_POOL_SIZE and RECEIPTDB_TENANT_SHARE")
    ap.add_argument("--port", type=int, default=56420)
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args(argv)

    from bench.harness import licensed, preflight, run_lock
    with run_lock():
        env = preflight(need=("receiptdb_ee", "fastapi", "uvicorn", "psycopg_pool", "httpx"))
        licensed("rbac", "metering")  # the parent's setup: the tenant and its key
        import psycopg
        from psycopg.rows import dict_row

        from receiptdb import Ledger
        from receiptdb_ee import metering, rbac
        dsn = _dsn()
        conn = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)
        drop(conn)
        led = Ledger.connect(dsn, DEFAULT)
        led.init_schema()
        led.close()
        rbac.install(conn)
        metering.install(conn)
        rbac.create_tenant(dsn, TENANT)
        key = rbac.create_key(conn, TENANT, ["read"], "bench")
        env["settings"] = conn.execute(
            "SELECT string_agg(name || '=' || setting, ', ' ORDER BY name) AS s FROM pg_settings WHERE name IN "
            "('synchronous_commit', 'commit_delay', 'wal_sync_method', 'fsync', 'shared_buffers', 'max_connections')"
        ).fetchone()["s"]
        results: dict = {
            "what": "one tenant's metered requests per second (counter: the Meter alone; api: GET /v1/whoami through "
                    "the API, metering off and on); exact when every request served is counted once",
            "replaces": "docs/enterprise/tenants.md 'Cost', laptop 2026-09-28: about 2,900 metered requests/s, 16 threads, "
                        "one tenant (no committed run)",
            "seconds_per_measurement": args.seconds, "warmup_s": args.warmup, "rounds": args.rounds,
            "api_workers": args.api_workers, "client_processes": args.client_processes,
            "server_pool_size": args.pool_size, "server_tenant_share": args.pool_size, "path": PATH,
            "machine": {"cpus": os.cpu_count(), "affinity": len(os.sched_getaffinity(0))
                        if hasattr(os, "sched_getaffinity") else None, "platform": platform.platform(),
                        "python": platform.python_version()},
            "dsn_host": _address(dsn), "environment": env, "counter": [], "api": []}
        try:
            if "counter" in args.arms:
                for n in args.threads:
                    r = counter(conn, n, args.seconds, args.warmup)
                    results["counter"].append(r)
                    print(f"counter {n:>3} threads: {r['per_second']:>9,.1f}/s p50 {r['p50_ms']} ms "
                          f"p99 {r['p99_ms']} ms exact={r['exact']}", flush=True)
            if "api" in args.arms:
                admin = secrets.token_urlsafe(24)
                runs: dict = {n: {"off": [], "on": []} for n in args.threads}
                for r in range(args.rounds):
                    for side in (("off", "on") if r % 2 == 0 else ("on", "off")):
                        features = ("rbac", "metering") if side == "on" else ("rbac",)
                        with Server(features, args.port, args.api_workers, args.pool_size, admin) as server:
                            for n in args.threads:
                                got = api(conn, args.port, key, n, args.client_processes, args.seconds, args.warmup,
                                          side == "on")
                                server.alive()
                                runs[n][side].append(got)
                                print(f"api {side:>3} {n:>3} threads (round {r + 1}): {got['per_second']:>9,.1f}/s "
                                      f"p50 {got['p50_ms']} ms p99 {got['p99_ms']} ms"
                                      + (f" exact={got['exact']}" if side == "on" else ""), flush=True)
                for n in args.threads:
                    off = statistics.median(x["per_second"] for x in runs[n]["off"])
                    on = statistics.median(x["per_second"] for x in runs[n]["on"])
                    results["api"].append({
                        "threads": n, "off_per_second": off, "on_per_second": on,
                        "on_over_off": round(on / off, 3) if off else None,
                        "exact": all(x["exact"] for x in runs[n]["on"]), "runs": runs[n]})
        finally:
            drop(conn)
            conn.close()
            print(json.dumps(results, indent=2, default=str))
            with open(args.out, "w") as f:
                json.dump(results, f, indent=2, default=str)


if __name__ == "__main__":
    main()
