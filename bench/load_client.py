"""bench.api_load's load generator: the client processes, and the load machine's side of a remote run.

Standard library only, so it runs as a script on a load machine's system Python with no virtualenv (Ubuntu 22.04's
python3, 3.10), as `bench/harness.py costs` does on the database machine:
    python3 bench/load_client.py < spec.json
reads one JSON spec on stdin (`host`, `port`, `key`, `scenario`, `bodies`, `src`, `model`, `seconds`, `threads`,
`processes`, `interval`), starts `processes` client processes against http://host:port, and prints one JSON line:
each process's results as `client` reports them, `elapsed_s` from the first process's start to the last's end, and
`host_cpu`, the whole machine's cores busy, in iowait and stolen over that window (its /proc/stat; None where there is
none), so a run shows whether the load generator was the limit. `bench.api_load --load-ssh` runs it over ssh.
Benchmark only: no product code reads any of it.
"""

from __future__ import annotations

import http.client
import json
import multiprocessing as mp
import queue as queue_module
import re
import sys
import threading
import time
import uuid
from pathlib import Path


def client(port: int, key: str, scenario: str, bodies: list[bytes], src: str, seconds: float, threads: int, queue,
           interval: float | None = None, t0: float | None = None, host: str = "127.0.0.1",
           model: str | None = None) -> None:
    """One load-generator process: `threads` keep-alive connections to host:port, each sending as fast as answered
    (closed loop), or, with `interval`, one request per `interval` seconds per connection, due at
    `t0 + offset + n * interval` (open loop; `t0` is shared by every process so the schedule is one). `model` names
    the embeddings' model in the write scenario (bench.bench's MODEL unless given)."""
    if scenario != "search" and model is None:
        from bench.bench import MODEL as model  # the local run's; a remote spec carries it
    stop = time.monotonic() + seconds
    lat: list[float] = []
    service: list[float] = []
    lag: list[float] = []
    errors = [0]
    samples: list[str] = []  # the first few errors, so a run with errors says what they were
    lock = threading.Lock()
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}

    def post(conn, path: str, body: bytes) -> dict:
        conn.request("POST", path, body=body, headers=headers)
        r = conn.getresponse()
        data = r.read()
        if r.status != 200:
            raise RuntimeError(f"{path} {r.status} {data[:200]!r}")
        return json.loads(data)

    def loop(n: int) -> None:
        conn = http.client.HTTPConnection(host, port, timeout=30)
        mine, mine_service, mine_lag, i = [], [], [], n
        due = (t0 or time.monotonic()) + (interval or 0) * n / threads  # connections spread over the interval
        while time.monotonic() < stop:
            if interval:
                now = time.monotonic()
                if now < due:
                    time.sleep(due - now)
                    now = due
                mine_lag.append((now - due) * 1000)
                due += interval
            t = time.perf_counter()
            try:
                if scenario == "search":
                    post(conn, "/v1/search", bodies[i % len(bodies)])
                else:
                    text = f"api write {uuid.uuid4()}"
                    rid = post(conn, "/v1/records", json.dumps(
                        {"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"}).encode())["id"]
                    post(conn, "/v1/embeddings", json.dumps(
                        {"model": model, "items": [{"record_id": rid, "vector": json.loads(bodies[i % len(bodies)])["vector"]}]}
                    ).encode())
                took = (time.perf_counter() - t) * 1000
                mine_service.append(took)
                mine.append(took + (mine_lag[-1] if interval else 0))  # open loop: from when it was due
            except Exception as e:  # noqa: BLE001 (counted, and the connection is replaced)
                with lock:
                    errors[0] += 1
                    if len(samples) < 3:
                        samples.append(f"{type(e).__name__}: {e}"[:300])
                conn.close()
                conn = http.client.HTTPConnection(host, port, timeout=30)
            i += threads
        with lock:
            lat.extend(mine)
            service.extend(mine_service)
            lag.extend(mine_lag)

    start = time.process_time()
    ts = [threading.Thread(target=loop, args=(n,)) for n in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    queue.put((lat, errors[0], time.process_time() - start, service, lag, samples))


def _proc_stat() -> tuple[list[int], int] | None:
    """/proc/stat's aggregate `cpu` line's fields and the number of `cpuN` lines (bench.dbwatch's `_cpu_line`)."""
    try:
        lines = Path("/proc/stat").read_text().splitlines()
        return [int(x) for x in lines[0].split()[1:]], sum(1 for line in lines[1:] if re.match(r"cpu\d+ ", line))
    except (OSError, ValueError, IndexError):
        return None


def host_cores(before: tuple[list[int], int] | None, after: tuple[list[int], int] | None) -> dict | None:
    """Cores busy, in iowait and stolen between two reads of /proc/stat, as bench.dbwatch's `cpu_cores` counts them."""
    if not before or not after:
        return None
    d = [y - x for x, y in zip(before[0], after[0])]
    d += [0] * (8 - len(d))
    total, ncpu = sum(d[:8]), after[1]
    if total <= 0:
        return {"busy": 0.0, "iowait": 0.0, "steal": 0.0, "cpus": ncpu}
    idle, iowait, steal = d[3], d[4], d[7]
    return {"busy": round((total - idle - iowait - steal) / total * ncpu, 2), "iowait": round(iowait / total * ncpu, 2),
            "steal": round(steal / total * ncpu, 2), "cpus": ncpu}


def run(spec: dict) -> dict:
    """The load machine's side: `processes` clients per the spec, their results, the window and the machine's CPU."""
    bodies = [b.encode() for b in spec["bodies"]]
    interval = spec.get("interval")
    t0 = time.monotonic() + 0.5 if interval else None  # open loop: one schedule on this machine's clock
    queue = mp.Queue()
    procs = [mp.Process(target=client, args=(spec["port"], spec["key"], spec["scenario"], bodies, spec["src"],
                                             spec["seconds"], spec["threads"], queue, interval, t0, spec["host"],
                                             spec.get("model")))
             for _ in range(spec["processes"])]
    before, t, started_at = _proc_stat(), time.perf_counter(), time.time()
    for p in procs:
        p.start()
    try:  # a process that died never puts its results: the sample fails instead of waiting for ssh's timeout
        wait = spec.get("results_timeout_s", spec["seconds"] + 60)
        results = [queue.get(timeout=wait) for _ in procs]
    except queue_module.Empty:
        for p in procs:
            p.kill()
        raise LoadFailed(f"{sum(not p.is_alive() for p in procs)} of {len(procs)} load processes gave no results "
                         f"within {wait:g} s (exit codes {[p.exitcode for p in procs]})") from None
    for p in procs:
        p.join()
    elapsed, after, ended_at = time.perf_counter() - t, _proc_stat(), time.time()
    # Latencies to the microsecond: the results cross the network as JSON (some 25 MB a sample unrounded)
    results = [([round(x, 3) for x in lat], err, cpu, [round(x, 3) for x in svc], [round(x, 3) for x in lag], samples)
               for lat, err, cpu, svc, lag, samples in results]
    return {"results": results, "elapsed_s": elapsed, "started_at": started_at, "ended_at": ended_at,
            "host_cpu": host_cores(before, after)}


class LoadFailed(RuntimeError):
    """The load machine's processes didn't all report (`run`)."""


if __name__ == "__main__":
    try:
        print(json.dumps(run(json.loads(sys.stdin.read()))), flush=True)
    except LoadFailed as e:
        print(json.dumps({"error": str(e)}), flush=True)
        sys.exit(1)
