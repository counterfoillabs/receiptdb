"""API throughput: `receipt serve` with 1, 2, 4 and 8 server processes. Usage:
    python -m bench.api_load [--chunks 100000] [--seconds 20] [--clients 64] [--workers 1 2 4 8] [--rate 500]
                             [--clients-per-process 8] [--repeat 2] [--pool-sizes 10 20 32] [--profile DIR]
                             [--pooler-dsn postgresql://receipt:receipt@10.0.0.3:54330/receipt]
                             [--out bench/results-api.json]
Loads a clustered corpus (COPY) and builds the HNSW index, then for each process count starts the API
(uvicorn --workers N) and drives it from separate load-generator processes over keep-alive connections:
  search: filtered vector search, k = 10 (commercial use, verified trust);
  write:  one chunk and its embedding, two requests, as an app ingesting one document part at a time.
Reports requests/s, p50/p95/p99 latency, and the CPU used by the server processes and by the load
generator, which runs on the same machine (so its share can be accounted for). With RECEIPTDB_DSN
pointing at another machine, the API talks to Postgres over the network, as in production. With
--load-ssh root@<load machine> --server-host <this machine's private address>, the load generator runs on that machine
instead (bench/load_client.py over ssh, on its system Python), the server listens on the private address, and each run
records `load_host` and `load_host_cpu`, the load machine's cores busy over the load's window (whether the load
generator was the limit); `server_cpu_cores` is this machine's server processes, as before.

With --clients-per-process K, a count of processes gets at least K connections each (more than --clients past
--clients / K processes), so a large count is driven to saturation while the small ones keep --clients (M5-36). With
--repeat N, each scenario at each count is measured N times, every sample kept in `runs` (`sample` 1 to N) and their
medians in `medians` (a single sample reads as a regression: FP-4). With --pool-sizes, each count runs at each
`RECEIPTDB_POOL_SIZE` (the gate's slots per process, P32); a count whose processes times the pool, and a few for the
step's own connections, exceed the database's `max_connections` is recorded as skipped, not run into refusals.

Closed loop by default: every connection sends its next request as soon as the last is answered, so the
server is measured at saturation and latency is what a client at that concurrency sees. With --rate,
open loop: requests are due at a fixed arrival rate (spread over the connections) whether or not earlier
ones have been answered, as traffic arrives in production; latency is counted from the moment a request
was due, so time spent waiting behind a slow one is included (no coordinated omission), and the result
says how far behind its schedule the load generator fell (`lag_p99_ms`, `behind_at_end_s`). A server
that can't sustain the rate shows lag growing for the whole run.

With --profile DIR, py-spy records the server's processes while each load runs (not while they start), into
DIR/api-<scenario>-<processes>.txt with its flame graph and top functions (bench/profiles.py): bench/run-all.sh's
`profile-api` step, separate from the `api` step, so no figure of that one is taken under a profiler.

With --pooler-dsn DSN, the server goes through PgBouncer in transaction mode at DSN (`RECEIPTDB_DSN` its address,
`RECEIPTDB_POOLER=transaction`, `RECEIPTDB_DIRECT_DSN` the database this step reaches directly): every request in one
transaction but a search, which by default opens none and sends each statement with the request's settings in one
pipeline (RECEIPTDB_SEARCH_IMPLICIT, on by default: an indexed search is one round trip). With that switch off
(`API_ENV="RECEIPTDB_SEARCH_IMPLICIT=0"`, the arm to compare with) the search is in the request's transaction too, and
with RECEIPTDB_SEARCH_FEWER_MESSAGES on takes its savepoint path. The setup, the database
sampler and the statements stay direct. Before the first sample the PgBouncer console (the DSN's user in its
`admin_users` or `stats_users`) must say the database is pooled in transaction mode, or the step refuses; the results'
`pooler` records its version and pool settings, and each run's `pooler_stats` is `SHOW STATS`'s counters for the
database over the sample (transactions, queries, server assignments), the evidence the requests went through it.
bench/run-all.sh's `API_POOLER=transaction` starts that PgBouncer on the database machine and hands its address here.

Beside each run's latencies (roadmap M4-61, P32), what the tail waited on: `gate`, the server's concurrency gate (the
requests that queued for a slot and their waits, from `bench.api_gate`, the server this step starts) and `database`,
each second's CPU on the database machine and its backends by state and wait event (`bench.dbwatch.DatabaseSampler`).
"""

import argparse
import http.client
import json
import multiprocessing as mp
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
import uuid
from contextlib import nullcontext
from pathlib import Path

import numpy as np
import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from receiptdb import Ledger, Policy, config
from receiptdb.ledger import DEFAULT_DSN

from . import api_gate, dbwatch, explain_search, profiles
from .bench import MODEL, Data, bulk_load
from .harness import RUNS, preflight, run_lock, track_pid
from .load_client import client

SCHEMA = "receipt_bench_api"
KEY = "bench-" + uuid.uuid4().hex
OUT = Path(__file__).parent / "results-api.json"
FILTER = {"min_trust": "verified", "commercial_use": True}
# PgBouncer's SHOW STATS counters a sample's delta is taken of; the two times are microseconds (PgBouncer 1.24): over a
# sample's seconds, the mean number of clients waiting for a server connection and of server connections in a transaction
POOLER_STATS = ("total_xact_count", "total_query_count", "total_server_assignment_count", "total_wait_time",
                "total_xact_time")



def _address(dsn: str) -> str:
    """Where `dsn` points, for the results: host, port and database, never the user or the password (a keyword DSN,
    or a URL with the password among its parameters, has no "@" before which they would all sit)."""
    from psycopg.conninfo import conninfo_to_dict
    d = conninfo_to_dict(dsn)
    return f"{d.get('host') or 'local'}:{d.get('port') or 5432}/{d.get('dbname') or ''}"

def _console(dsn: str) -> tuple[str, str]:
    """A PgBouncer DSN's console (its `pgbouncer` database) and the database name the DSN pools."""
    info = conninfo_to_dict(dsn)
    return make_conninfo(dsn, dbname="pgbouncer"), info.get("dbname") or info.get("user") or "receipt"


def _show(conn, what: str) -> list[dict]:
    cur = conn.execute(f"SHOW {what}")
    names = [d.name for d in cur.description or ()]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def pooler_check(dsn: str, wait: float = 30) -> dict:
    """--pooler-dsn's PgBouncer, from its console: refuses (SystemExit) unless the database the DSN names is pooled in
    transaction mode; else its version and the settings a figure through it turns on."""
    console, db = _console(dsn)
    deadline = time.monotonic() + wait
    while True:  # run-all.sh starts PgBouncer just before the step: a few seconds to listen
        try:
            with psycopg.connect(console, autocommit=True, connect_timeout=5) as c:
                config = {r["key"]: r["value"] for r in _show(c, "CONFIG")}
                row = next((r for r in _show(c, "DATABASES") if r["name"] == db), None)
                version = (_show(c, "VERSION") or [{}])[0].get("version")
            break
        except psycopg.OperationalError as e:
            if time.monotonic() > deadline:
                raise SystemExit(f"--pooler-dsn: PgBouncer's console at {dsn.split('@')[-1]} didn't answer within "
                                 f"{wait:g} s: {str(e).strip()[:300]}") from None
            time.sleep(0.5)
        except psycopg.Error as e:
            raise SystemExit(f"--pooler-dsn: PgBouncer's console isn't readable ({type(e).__name__}: {str(e).strip()}); "
                             "the DSN's user must be in its admin_users or stats_users") from None
    if row is None:
        raise SystemExit(f"--pooler-dsn: PgBouncer pools no database named {db!r}")
    mode = row.get("pool_mode") or config.get("pool_mode")
    if mode != "transaction":
        raise SystemExit(f"--pooler-dsn: PgBouncer pools {db!r} in {mode} mode; this mode is for transaction pooling")
    return {"mode": mode, "version": version, "address": _address(dsn), "pool_size": row.get("pool_size"),
            "max_client_conn": int(config["max_client_conn"]), "server_reset_query": config.get("server_reset_query"),
            # transaction mode runs the reset query only with server_reset_query_always on (off by default)
            "server_reset_query_always": config.get("server_reset_query_always")}


def pooler_stats(dsn: str) -> dict:
    """PgBouncer's cumulative counters for the database --pooler-dsn names (`SHOW STATS`)."""
    console, db = _console(dsn)
    with psycopg.connect(console, autocommit=True, connect_timeout=5) as c:
        row = next((r for r in _show(c, "STATS") if r["database"] == db), {})
    return {k: int(row[k]) for k in POOLER_STATS if row.get(k) is not None}


def pooler_delta(before: dict, after: dict, seconds: float) -> dict:
    """A sample's SHOW STATS delta, with the two times as means over the sample: `clients_waiting_mean` (clients queued
    for a server connection: the pool capped the cell when it is well above 0) and `servers_busy_mean` (server
    connections in a transaction, against the pool's size). PgBouncer 1.24's transaction time counts a client's wait
    for its server too (measured 2026-11-09: 137.9 s of it with 71.0 s of waiting over about 8.8 s on a pool of 8, the
    rest 7.6 servers), so the servers' share is the transaction time less the wait. A transaction that straddles the
    sample's start or end has its wait and its time split differently, so a short, heavily queued sample can put
    `servers_busy_mean` slightly past the pool's size."""
    out = {k: after[k] - before.get(k, 0) for k in after}
    if seconds > 0 and "total_wait_time" in out:
        out["clients_waiting_mean"] = round(out["total_wait_time"] / 1e6 / seconds, 2)
        if "total_xact_time" in out:
            out["servers_busy_mean"] = round((out["total_xact_time"] - out["total_wait_time"]) / 1e6 / seconds, 2)
    return out


def server_env(args) -> dict:
    """The server's database settings: none beyond this step's environment, or with --pooler-dsn the PgBouncer's
    address, transaction pooling and the direct DSN the server's own direct connections take."""
    pooled = getattr(args, "pooler_dsn", None)
    if not pooled:
        return {}
    direct = os.environ.get("RECEIPTDB_DIRECT_DSN") or os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)
    return {"RECEIPTDB_DSN": pooled, "RECEIPTDB_POOLER": "transaction", "RECEIPTDB_DIRECT_DSN": direct}


def cpu_seconds(pids: list[int]) -> float | None:
    """User + system CPU of these processes (Linux /proc; `ps` elsewhere, to the hundredth of a second); None when
    neither answers."""
    total = 0.0
    if not Path("/proc/self").exists():
        out = subprocess.run(["ps", "-o", "time=", "-p", ",".join(map(str, pids))], capture_output=True, text=True).stdout
        try:
            for line in out.split():  # [[dd-]hh:]mm:ss.ss
                days, _, clock = line.rpartition("-")
                parts = [float(x) for x in clock.split(":")]
                total += sum(v * 60 ** i for i, v in enumerate(reversed(parts))) + (int(days) * 86400 if days else 0)
        except ValueError:
            return None
        return total if out.strip() else None
    try:
        tick = os.sysconf("SC_CLK_TCK")
        for pid in pids:
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            total += (int(fields[11]) + int(fields[12])) / tick
    except (OSError, ValueError, IndexError):
        return None
    return total


def cpu_detail(pids: list[int]) -> dict | None:
    """User and system CPU seconds and voluntary and involuntary context switches of these processes and their threads
    (Linux /proc; None elsewhere): whether a regime's CPU is Python's or the kernel's, and how often threads hand off
    (Fable's read of M5-36: the GIL hand-off's price on the machine)."""
    out = {"user_s": 0.0, "system_s": 0.0, "voluntary_switches": 0, "involuntary_switches": 0}
    try:
        tick = os.sysconf("SC_CLK_TCK")
        for pid in pids:
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            out["user_s"] += int(fields[11]) / tick
            out["system_s"] += int(fields[12]) / tick
            for task in Path(f"/proc/{pid}/task").iterdir():
                for line in (task / "status").read_text().splitlines():
                    if line.startswith("voluntary_ctxt_switches:"):
                        out["voluntary_switches"] += int(line.split()[1])
                    elif line.startswith("nonvoluntary_ctxt_switches:"):
                        out["involuntary_switches"] += int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return out


def server_pids(root: int) -> list[int]:
    out = subprocess.run(["pgrep", "-P", str(root)], capture_output=True, text=True).stdout.split()
    return [root, *map(int, out)]


def _cpus(text: str | None) -> set[int]:
    """A CPU list ("0-3,8-11") as a set; empty when not given."""
    out: set[int] = set()
    for part in (text or "").split(","):
        if part:
            lo, _, hi = part.partition("-")
            out.update(range(int(lo), int(hi or lo) + 1))
    return out


def _workers_cpus(port: int, workers: int, host: str = "127.0.0.1") -> dict:
    """What each worker reports in /v1/status's `process` (M5-41), by pid: asked until every worker has answered or
    fifty tries; empty on code without the field."""
    seen: dict = {}
    for _ in range(50):
        try:
            c = http.client.HTTPConnection(host, port, timeout=5)
            c.request("GET", "/v1/status", headers={"Authorization": f"Bearer {KEY}"})
            proc = json.loads(c.getresponse().read()).get("process")
        except (OSError, ValueError):
            continue
        if not proc:
            return {}
        seen[str(proc["pid"])] = {"cpus": proc["cpus"], "pinned": proc["pinned"], "reason": proc["reason"]}
        if len(seen) >= workers:
            break
    return seen


def measure(workers: int, scenario: str, bodies: list[bytes], src: str, args, schema: str = SCHEMA) -> dict:
    """Start the API with `workers` processes on `schema` and drive it for `args.seconds`. The server's PID
    is recorded in bench/runs/pids/ while it runs, so a run killed outright leaves something the next
    run's preflight finds and terminates; a normal exit or a SIGTERM stops it here."""
    port = 8600 + workers
    host = getattr(args, "server_host", None) or "127.0.0.1"  # --server-host: the private address a load machine reaches
    # Warnings only: the server's access line per request (M1-09) would be a write per request, and its
    # output goes to a file, never a pipe (a pipe nobody reads fills after a few hundred lines and the
    # server blocks on the next write, which looked like requests timing out).
    RUNS.mkdir(parents=True, exist_ok=True)
    gate = RUNS / f"api-gate-{port}"  # each server process's gate counts (bench.api_gate), this run's only
    shutil.rmtree(gate, ignore_errors=True)
    gate.mkdir()
    env = {**os.environ, "RECEIPTDB_SCHEMA": schema, "RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS": "off",
           "RECEIPTDB_LOG_LEVEL": "warning", api_gate.DIR: str(gate), **server_env(args),
           **({"RECEIPTDB_POOL_SIZE": str(args.pool_size)} if getattr(args, "pool_size", None) else {})}
    pin = getattr(args, "pin", None)
    if pin:  # M5-41: the server's own pinning, as `receipt serve` hands it to its workers (bare uvicorn pins nothing)
        env.update({"RECEIPTDB_PIN_SLOTS": str(workers), "RECEIPTDB_PIN_PORT": f"{host}:{port}",
                    "RECEIPTDB_PIN_WORKERS": pin, "RECEIPTDB_PIN_CORES": str(args.pin_cores)})
    load = _cpus(getattr(args, "load_cpus", None))
    rest = sorted(set(os.sched_getaffinity(0)) - load) if load else None  # the server keeps off the load's CPUs
    log = RUNS / f"api-server-{port}.log"
    with log.open("ab") as err:
        server = subprocess.Popen([sys.executable, "-m", "uvicorn", "--factory", "bench.api_gate:create_app",
                                   "--host", host, "--port", str(port), "--workers", str(workers),
                                   "--log-level", "warning", "--no-access-log"], env=env,
                                  stdout=subprocess.DEVNULL, stderr=err,
                                  preexec_fn=(lambda: os.sched_setaffinity(0, rest)) if rest else None)
    with track_pid(server.pid, f"api_load uvicorn --workers {workers} on :{port}"):
        out = _drive(server, port, workers, scenario, bodies, src, args, log, host)
    out["gate"] = api_gate.summarise(gate, workers)
    shutil.rmtree(gate, ignore_errors=True)
    return out


def _drive(server, port: int, workers: int, scenario: str, bodies: list[bytes], src: str, args, log: Path,
           host: str = "127.0.0.1") -> dict:
    rate = getattr(args, "rate", None)
    sampler = watch = None
    try:
        for _ in range(150):
            try:
                c = http.client.HTTPConnection(host, port, timeout=2)
                c.request("GET", "/health")
                if c.getresponse().status == 200:
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise SystemExit(f"the server didn't start; the end of {log}:\n" + log.read_text()[-2000:])
        time.sleep(1)  # let every worker finish starting
        pinned = _workers_cpus(port, workers, host)
        procs = args.load_processes
        threads = max(1, args.clients // procs)
        # Open loop: the rate is shared by every connection, and every process starts from one clock.
        interval = procs * threads / rate if rate else None
        t0 = time.monotonic() + 0.5 if rate else None
        remote = getattr(args, "load_ssh", None)
        queue = mp.Queue()
        clients = [] if remote else [
            mp.Process(target=client, args=(port, KEY, scenario, bodies, src, args.seconds, threads, queue, interval, t0,
                                            host, MODEL)) for _ in range(procs)]
        pids = server_pids(server.pid)
        prof = getattr(args, "profile", None)
        watch = psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN), autocommit=True)
        sampler = dbwatch.DatabaseSampler(watch).start()
        pooled = getattr(args, "pooler_dsn", None)
        pool_before = pooler_stats(pooled) if pooled else None
        with profiles.attach(server.pid, Path(prof) / f"api-{scenario}-{workers}.txt") if prof else nullcontext():
            before, detail_before = cpu_seconds(pids), cpu_detail(pids)
            t = time.perf_counter()
            load = _cpus(getattr(args, "load_cpus", None))
            mine = os.sched_getaffinity(0) if load else None
            if load:  # the load generator on its own CPUs: the clients inherit this process's affinity at start
                os.sched_setaffinity(0, load)
            try:
                for p in clients:
                    p.start()
            finally:
                if mine:
                    os.sched_setaffinity(0, mine)
            if remote:  # the load machine's processes over ssh; the window is theirs (no ssh or spec transfer in it)
                far = remote_load(remote, args, {"host": host, "port": port, "key": KEY, "scenario": scenario,
                                                 "bodies": [b.decode() for b in bodies], "src": src, "model": MODEL,
                                                 "seconds": args.seconds, "threads": threads, "processes": procs,
                                                 "interval": interval})
                results, elapsed, window = far["results"], far["elapsed_s"], (far["started_at"], far["ended_at"])
            else:
                results = [queue.get() for _ in clients]
                for p in clients:
                    p.join()
                elapsed = time.perf_counter() - t
            after, detail_after = cpu_seconds(pids), cpu_detail(pids)
        pool_after = pooler_stats(pooled) if pooled else None
        # remote: the DB's figures over the load's own window, not the ssh and transfer around it
        database, sampler = sampler.stop(window if remote else None), None
    finally:
        if sampler is not None:  # the load failed: the sampler's thread stops before its connection closes
            sampler.stop()
        if watch is not None:
            watch.close()
        server.terminate()
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
    lat = sorted(x for r in results for x in r[0])
    errors = sum(r[1] for r in results)
    load_cpu = sum(r[2] for r in results)
    service = sorted(x for r in results for x in r[3])
    lag = sorted(x for r in results for x in r[4])
    samples = [x for r in results for x in r[5]][:3]

    def pct(xs, p):
        return round(xs[min(len(xs) - 1, int(len(xs) * p / 100))], 2) if xs else None
    per_op = 2 if scenario == "write" else 1
    out = {
        "server_processes": workers, "scenario": scenario, "clients": args.clients, "mode": "open" if rate else "closed",
        "ops_per_s": round(len(lat) / elapsed, 1), "requests_per_s": round(per_op * len(lat) / elapsed, 1),
        "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95), "p99_ms": pct(lat, 99),
        "mean_ms": round(statistics.fmean(lat), 2) if lat else None,
        "errors": errors, **({"error_samples": samples} if samples else {}),
        **({"workers_cpus": pinned} if pinned else {}),
        "server_cpu_cores": round((after - before) / elapsed, 2) if before is not None and after is not None else None,
        **({"server_cpu_detail": {k: round((detail_after[k] - detail_before[k]) / elapsed, 2) for k in detail_after}}
           if detail_before and detail_after else {}),  # per second: user and system cores, switches (Fable's M5-36 read)
        "load_generator_cpu_cores": round(load_cpu / elapsed, 2),
        "load_host": remote.rpartition("@")[2] if remote else "local",  # where the load generator ran
        **({"load_host_cpu": far["host_cpu"]} if remote else {}),  # the load machine's whole CPU over the window
        "database": database,
        **({"pooler_stats": pooler_delta(pool_before, pool_after, elapsed)} if pooled else {}),
    }
    if scenario == "search":  # searches/s per busy vCPU on each side, from the CPU the step measured above
        ops, db_busy = out["ops_per_s"], (database or {}).get("cpu_busy_cores_mean")
        out["searches_per_s_per_api_vcpu"] = round(ops / out["server_cpu_cores"], 1) if out["server_cpu_cores"] else None
        out["searches_per_s_per_db_vcpu"] = round(ops / db_busy, 1) if db_busy else None
    if rate:  # latency above is from when each request was due; service time is from when it was sent
        out.update({"offered_ops_per_s": rate, "service_p50_ms": pct(service, 50), "service_p99_ms": pct(service, 99),
                    "lag_p50_ms": pct(lag, 50), "lag_p99_ms": pct(lag, 99),
                    "behind_at_end_s": round(max(lag[-1] if lag else 0, 0) / 1000, 2)})
    return out


def remote_load(target: str, args, spec: dict) -> dict:
    """bench/load_client.py on the load machine (`target`, an ssh destination) with `spec` on its stdin: its
    processes' results, their window and the machine's CPU (bench.load_client.run)."""
    cmd = ["ssh", "-o", "BatchMode=yes", target, f"cd {args.load_dir} && {args.load_python} bench/load_client.py"]
    try:
        r = subprocess.run(cmd, input=json.dumps(spec), capture_output=True, text=True, timeout=args.seconds + 300)
    except subprocess.TimeoutExpired:  # stop what it left there, or the next sample competes with it
        subprocess.run(["ssh", "-o", "BatchMode=yes", target, "pkill -f load_client.py"], capture_output=True, timeout=60)
        raise SystemExit(f"the load on {target} didn't finish within {args.seconds + 300:g} s; its processes killed")
    if r.returncode != 0 or not r.stdout.strip():
        raise SystemExit(f"the load on {target} failed (exit {r.returncode}): {r.stdout[-1000:]} {r.stderr[-2000:]}")
    return json.loads(r.stdout.strip().splitlines()[-1])


def k_mix(text: str) -> list[int]:
    """--k-mix's value: k values from 1 to 200 (the API's bound), comma-separated."""
    try:
        ks = [int(x) for x in text.split(",") if x.strip()]
    except ValueError:
        raise argparse.ArgumentTypeError(f"not comma-separated integers: {text!r}") from None
    if not ks or any(not 1 <= k <= 200 for k in ks):
        raise argparse.ArgumentTypeError(f"each k from 1 to 200: {text!r}")
    return ks


def search_bodies(vectors, ks: list[int], mode: str = "vector", chunks: int = 0) -> list[bytes]:
    """The search scenario's request bodies: each vector with the step's filter and the next of `ks` in turn. With
    `mode` "hybrid" each also carries a keyword query, `chunk N` for a chunk the load wrote (bulk_load's text), so the
    keyword side matches one chunk and its source's neighbours by prefix: the hybrid path's statements, not its recall."""
    rng = np.random.default_rng(1)
    out = []
    for i, q in enumerate(vectors):
        body = {"vector": q.tolist(), "model": MODEL, "k": ks[i % len(ks)], "policy": FILTER}
        if mode == "hybrid":
            body |= {"mode": "hybrid", "query": f"chunk {int(rng.integers(max(chunks, 1)))}"}
        out.append(json.dumps(body).encode())
    return out


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunks", type=int, default=100_000)
    ap.add_argument("--search-mode", choices=("vector", "hybrid"), default="vector",
                    help="the search scenario's requests: vector only (the default) or hybrid, with a keyword query")
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--clients", type=int, default=64, help="concurrent connections in total")
    ap.add_argument("--load-processes", type=int, default=4)
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    ap.add_argument("--scenarios", nargs="+", default=["search", "write"])
    ap.add_argument("--rate", type=float, default=None,
                    help="open loop: operations per second in total, spread over the connections (default: closed loop)")
    ap.add_argument("--clients-per-process", type=int, default=0,
                    help="at least this many connections per server process (default: --clients at every count)")
    ap.add_argument("--repeat", type=int, default=1, help="samples per scenario and count; their medians in `medians`")
    ap.add_argument("--pool-sizes", type=int, nargs="+", default=None,
                    help="RECEIPTDB_POOL_SIZE values to run each count at (default: the environment's, else 10)")
    ap.add_argument("--pin", choices=("auto", "off"), default=None,
                    help="the server's own worker pinning (M5-41), as `receipt serve` sets it; default: none set")
    ap.add_argument("--pin-cores", type=int, default=config.default("RECEIPTDB_PIN_CORES"),
                    help="RECEIPTDB_PIN_CORES with --pin (default: the setting's, as `receipt serve` has it)")
    ap.add_argument("--load-cpus", default=None,
                    help="CPUs for the load generator (\"24-31\"); the server then runs on the others (Linux)")
    ap.add_argument("--load-ssh", default=None,
                    help="run the load generator on this machine over ssh (root@10.0.0.4), bench/load_client.py on its "
                         "system Python; the server then listens on --server-host")
    ap.add_argument("--server-host", default=None,
                    help="the address the server listens on and the load connects to (default 127.0.0.1)")
    ap.add_argument("--load-python", default="python3", help="the load machine's Python, with --load-ssh")
    ap.add_argument("--load-dir", default="/opt/receiptdb", help="the repository on the load machine, with --load-ssh")
    ap.add_argument("--profile-top", type=Path, default=None,
                    help="after the measured samples, one more search sample at the largest count under py-spy, into "
                         "this directory: `profiled_sample` in the results, never in `runs` or `medians`")
    ap.add_argument("--profile-seconds", type=float, default=30, help="that sample's length, with --profile-top")
    ap.add_argument("--k-mix", type=k_mix, default=[10],
                    help="the searches' k, comma-separated (e.g. 5,10,25,50): the bodies take them in turn, so an A/B "
                         "of RECEIPTDB_SEARCH_GENERIC_PLAN shows whether several k thrash its prepared statements "
                         "(default 10)")
    ap.add_argument("--explain-search", action="store_true",
                    help="after the samples, one search's plan as it ran (EXPLAIN ANALYZE, BUFFERS, via auto_explain) "
                         "under this step's settings: `search_plan` in the results (bench/explain_search.py)")
    ap.add_argument("--pooler-dsn", default=None,
                    help="the server through PgBouncer in transaction mode at this DSN (RECEIPTDB_POOLER=transaction, "
                         "RECEIPTDB_DIRECT_DSN this step's own database); its console must say so, or the step refuses")
    ap.add_argument("--pooler-wait", type=float, default=30,
                    help="seconds to wait for PgBouncer's console to answer, with --pooler-dsn (run-all.sh gives 0 when "
                         "its start failed, so the step refuses at once)")
    ap.add_argument("--profile", type=Path, help="py-spy profiles of the server into this directory (bench/profiles.py)")
    ap.add_argument("--out", type=Path, default=OUT)
    return ap


def main() -> None:
    args = parser().parse_args()
    if args.load_ssh and args.load_cpus:
        raise SystemExit("--load-cpus is for a load on this machine; --load-ssh runs it on another")
    if args.load_ssh and not args.server_host:
        raise SystemExit("--load-ssh needs --server-host: the address the load machine reaches this one on")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))  # so the server started below is stopped on the way out

    with run_lock():
        preflight(need=("fastapi", "uvicorn"))
        pooler = pooler_check(args.pooler_dsn, args.pooler_wait) if args.pooler_dsn else None  # before the load: a wrong one refuses now
        if (args.profile or args.profile_top) and (why := profiles.can_attach()):
            raise SystemExit(f"py-spy can't attach: {why}")
        data = Data("clustered", 384, np.random.default_rng(0))
        led = Ledger.connect(schema=SCHEMA)
        led.init_schema(reset=True)
        bulk_load(led, data, args.chunks)
        led.create_ann_index(MODEL, 384)
        src = led.put_source("api write target", f"bench://api/{uuid.uuid4()}", {"trust": "verified", "license": "internal"})
        led.close()
        bodies = search_bodies(data.sample(500), args.k_mix, args.search_mode, args.chunks)

        out = {"chunks": args.chunks, "seconds": args.seconds, "clients": args.clients, "rate": args.rate,
               **({"profiled": "py-spy attached to the server: these figures are under the profiler"} if args.profile else {}),
               "load_processes": args.load_processes, "k_mix": args.k_mix, "search_mode": args.search_mode, "dsn_host": _address(os.environ["RECEIPTDB_DSN"]) if os.environ.get("RECEIPTDB_DSN") else "local",
               "pin": args.pin, "pin_cores": args.pin_cores if args.pin else None, "load_cpus": args.load_cpus,
               **({"load_ssh": args.load_ssh, "server_host": args.server_host} if args.load_ssh else {}),
               "pooler": pooler or "none",
               "server_vcpus": server_vcpus(args.load_cpus),
               **({"server_cpus_note": os.environ["RECEIPTDB_BENCH_CPUS_NOTE"]}  # run-all.sh's API_VCPUS, in words
                  if os.environ.get("RECEIPTDB_BENCH_CPUS_NOTE") else {}), "runs": []}
        stats = psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN), autocommit=True)
        out["max_connections"] = int(stats.execute("SHOW max_connections").fetchone()[0])
        before = dbwatch.statements_snapshot(stats)  # after the load and the index: the samples' statements only
        pools = args.pool_sizes or [int(os.environ.get("RECEIPTDB_POOL_SIZE") or 10)]
        for scenario in args.scenarios:
            for workers in args.workers:
                for pool in pools:
                    at = argparse.Namespace(**{**vars(args), "clients": clients_for(workers, args), "pool_size": pool})
                    if why := too_many(workers, pool, out["max_connections"], pooler):
                        r = {"server_processes": workers, "scenario": scenario, "pool_size": pool, "skipped": why}
                        out["runs"].append(r)
                        print(json.dumps(r), flush=True)
                        continue
                    for n in range(1, args.repeat + 1):
                        r = measure(workers, scenario, bodies, src, at)
                        r["pool_size"] = pool
                        if args.repeat > 1:
                            r["sample"] = n
                        out["runs"].append(r)
                        print(json.dumps(r), flush=True)
                        args.out.write_text(json.dumps(out, indent=2))  # each sample kept if the step is cut short
        if args.repeat > 1:
            out["medians"] = medians(out["runs"])
        # The database's side of the samples (pg_stat_statements between the snapshots), before any profiled sample
        out["statements"] = dbwatch.statements_delta(before, dbwatch.statements_snapshot(stats))
        if args.explain_search and "search" in args.scenarios:  # after the delta: its searches are in no figure
            try:
                out["search_plan"] = explain_search.capture(SCHEMA, MODEL, data.sample(explain_search.WARM + 1),
                                                            Policy(**FILTER))
            except Exception as e:  # noqa: BLE001 - recorded; the samples stand
                out["search_plan"] = {"failed": f"{type(e).__name__}: {e}"}
        args.out.write_text(json.dumps(out, indent=2))
        if args.profile_top:  # a sample of its own, after the headline ones, so py-spy's cost is in no reported figure
            r = profiled_sample(args, pools[0], bodies, src)
            out["profiled_sample"] = r
            print(json.dumps(r), flush=True)
            args.out.write_text(json.dumps(out, indent=2))
        stats.close()


def profiled_sample(args, pool: int, bodies: list[bytes], src: str) -> dict:
    """--profile-top's sample: one search sample at the largest count under py-spy. A failure of py-spy or its load
    is recorded (`failed`) and the step goes on to exit 0, the measured samples standing; a SIGTERM (the handler's
    exit 143: run-all.sh's cleanup stopping the step) is not a failure, and stops it."""
    scenario = "search" if "search" in args.scenarios else args.scenarios[0]
    workers = max(args.workers)
    at = argparse.Namespace(**{**vars(args), "clients": clients_for(workers, args), "pool_size": pool,
                               "profile": args.profile_top, "seconds": args.profile_seconds})
    try:
        r = measure(workers, scenario, bodies, src, at)
    except SystemExit as e:
        if e.code == 143:
            raise
        r = {"server_processes": workers, "scenario": scenario, "failed": str(e)}
    r.update({"pool_size": pool, "profile": str(args.profile_top / f"api-{scenario}-{workers}.svg"),
              "profiled": "py-spy attached to the server for this sample alone: not a figure (see runs)"})
    return r


def server_vcpus(load_cpus: str | None) -> int:
    """The CPUs the server may run on: this process's (run-all.sh's API_VCPUS narrows them with taskset), less
    --load-cpus'."""
    mine = os.sched_getaffinity(0) if hasattr(os, "sched_getaffinity") else set(range(os.cpu_count() or 1))
    return len(set(mine) - _cpus(load_cpus)) or len(mine)


SPARE_CONNECTIONS = 10  # the step's own (the sampler's, the setup's) and Postgres's reserved ones


def too_many(workers: int, pool: int, max_connections: int, pooler: dict | None) -> str | None:
    """Why a count at a pool can't run, or None: directly, its connections and a few spare past the database's
    max_connections; through a pooler (whose server pool bounds the database's side), past its max_client_conn, or its
    server pool and a few spare past max_connections (the default pass runs Postgres's 100)."""
    if pooler:
        if workers * pool > pooler["max_client_conn"]:
            return f"{workers} x {pool} connections exceed PgBouncer's max_client_conn {pooler['max_client_conn']}"
        if (pooler.get("pool_size") or 0) + SPARE_CONNECTIONS > max_connections:
            return (f"PgBouncer's pool of {pooler['pool_size']} server connections and {SPARE_CONNECTIONS} spare exceed "
                    f"max_connections {max_connections}")
        return None
    if workers * pool + SPARE_CONNECTIONS > max_connections:
        return f"{workers} x {pool} connections and {SPARE_CONNECTIONS} spare exceed max_connections {max_connections}"
    return None


def clients_for(workers: int, args) -> int:
    """The connections for `workers` server processes: --clients, or --clients-per-process each if that is more."""
    return max(args.clients, args.clients_per_process * workers)


MEDIAN_KEYS = ("requests_per_s", "ops_per_s", "p50_ms", "p95_ms", "p99_ms", "server_cpu_cores", "load_generator_cpu_cores",
               "searches_per_s_per_api_vcpu", "searches_per_s_per_db_vcpu")


def medians(runs: list[dict]) -> list[dict]:
    """Per scenario and process count, the median of each figure over its samples (None where a sample had none)."""
    groups: dict[tuple, list[dict]] = {}
    for r in runs:
        if "skipped" not in r:
            groups.setdefault((r["scenario"], r["server_processes"], r.get("pool_size")), []).append(r)
    out = []
    for (scenario, workers, pool), rs in groups.items():
        row = {"scenario": scenario, "server_processes": workers, "pool_size": pool, "clients": rs[0]["clients"],
               "samples": len(rs)}
        for k in MEDIAN_KEYS:
            xs = [r[k] for r in rs if r.get(k) is not None]
            row[k] = round(statistics.median(xs), 2) if xs else None
        out.append(row)
    return out


if __name__ == "__main__":
    main()
