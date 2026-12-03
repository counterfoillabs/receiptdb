"""The failover measurement on the local pair (M5-46 piece 8a, the design's D2 figures): what a failover loses, and the
time from the fault to the first write that succeeds after it.

    python -m bench.faults.failover --mode sync  --runs 3 --out bench/runs/failover
    python -m bench.faults.failover --mode async --runs 3 --out bench/runs/failover
    python -m bench.faults.failover --mode async --lag 3 --runs 3 --out bench/runs/failover

One run: `pair.py`'s primary and standby in the mode named, the VIP (a `CutProxy`) on the primary, and `receipt serve`
(two workers, `RECEIPTDB_DSN` and `RECEIPTDB_DIRECT_DSN` both through the VIP, no pooler). Documents to erase are
written first. Then `--writers` clients each write sources (`POST /v1/sources`, a new URI each) back to back and one
client erases the seeded documents (`POST /v1/erase`) one after another, each call's start, end and answer kept. After
`--warmup` seconds the primary is killed (SIGKILL of its postmaster), the standby promoted (`pg_promote`, waited for)
and the VIP repointed to it with its live connections reset: a failover with no detection delay, so the times below are
the product's part, not a platform's (Patroni's or a managed service's detection and DNS come on top). With `--lag S`
(asynchronous only) the standby is cut off the pair's network S seconds before the kill, reconnected after it and
promoted: a standby that had fallen behind, which loses the acknowledged tail deterministically. The load runs
`--after` seconds more, then stops.

Each run reports, read on the promoted node directly:

- **lost**: acknowledged writes (a 200 with the source's ID) whose record the new primary doesn't have, and
  acknowledged erasures whose document's records the new primary holds un-erased (an erasure that came back);
- **time to first success**: from the kill (once `docker compose kill` has returned) to the end of the first
  acknowledged write invoked after it, and the same from the repoint; the promotion's own seconds;
- the requests that failed meanwhile, by answer (503, transport errors), and writes that failed but committed;
- whether the new primary forked the change feed (`feed_fork` in the event log) and the server noticed the new
  incarnation (its log's warning).

Every container is the pair's (`--project`, which `pair.py` requires to start with `nsha`); the ports are the
caller's (`--port-base`: primary, standby, VIP; `--api-port`). `report.json` and `server.log` go in `--out`/<run>."""

from __future__ import annotations

import argparse
import json
import threading
import time
from pathlib import Path

import httpx

from bench.faults.pair import PORT_BASE, PROJECT, SUBNET, Pair
from bench.faults.server import API_KEY, Server, ServerConfig

SCHEMA = "failover"


class Load:
    """The writers and the eraser: each call's (kind, key, t0, t1, status, detail), times relative to `t_zero`."""

    def __init__(self, base: str, writers: int, erase_uris: list[str], t_zero: float, erase_interval: float):
        self.base, self.writers, self.erase_uris, self.t_zero = base, writers, erase_uris, t_zero
        self.erase_interval = erase_interval
        self.calls: list[dict] = []
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.threads: list[threading.Thread] = []

    def _record(self, **c) -> None:
        with self.lock:
            self.calls.append(c)

    def _post(self, http: httpx.Client, path: str, body: dict) -> tuple[float, float, str, dict | None]:
        t0 = time.monotonic() - self.t_zero
        try:
            r = http.post(path, json=body)
            status, out = str(r.status_code), (r.json() if r.headers.get("content-type", "").startswith(
                "application/json") else None)
        except httpx.HTTPError as e:
            status, out = type(e).__name__, None
        return t0, time.monotonic() - self.t_zero, status, out

    def _writer(self, w: int) -> None:
        with httpx.Client(base_url=self.base, headers={"Authorization": f"Bearer {API_KEY}"}, timeout=30) as http:
            n = 0
            while not self.stop.is_set():
                uri = f"doc://fo-w{w}-{n}"
                t0, t1, status, out = self._post(http, "/v1/sources",
                                                 {"uri": uri, "text": f"Failover write {w}-{n} at {time.time()}."})
                self._record(kind="write", key=uri, id=(out or {}).get("id") if status == "200" else None,
                             t0=t0, t1=t1, status=status)
                n += 1

    def _eraser(self) -> None:
        with httpx.Client(base_url=self.base, headers={"Authorization": f"Bearer {API_KEY}"}, timeout=30) as http:
            for uri in self.erase_uris:
                if self.stop.is_set():
                    return
                t0, t1, status, out = self._post(http, "/v1/erase", {"uri": uri, "reason": "failover run"})
                self._record(kind="erase", key=uri, t0=t0, t1=t1, status=status,
                             records=len((out or {}).get("records") or []) if status == "200" else None)
                self.stop.wait(self.erase_interval)

    def start(self) -> None:
        self.threads = [threading.Thread(target=self._writer, args=(w,), daemon=True) for w in range(self.writers)]
        self.threads.append(threading.Thread(target=self._eraser, daemon=True))
        for t in self.threads:
            t.start()

    def finish(self) -> None:
        self.stop.set()
        for t in self.threads:
            t.join(60)


def seed(base: str, n: int) -> list[str]:
    uris = [f"doc://fo-erase-{i}" for i in range(n)]
    with httpx.Client(base_url=base, headers={"Authorization": f"Bearer {API_KEY}"}, timeout=30) as http:
        for u in uris:
            http.post("/v1/sources", json={"uri": u, "text": f"To be erased during the failover run: {u}."}
                      ).raise_for_status()
    return uris


def run_once(a, name: str) -> dict:
    out = Path(a.out) / name
    out.mkdir(parents=True, exist_ok=True)
    pair = Pair(a.project, a.port_base, subnet=a.subnet)
    pair.up(a.mode)
    vip = pair.vip()
    vip_addr = f"127.0.0.1:{pair.vip_port}"
    cfg = ServerConfig(pg=vip_addr, proxy_port=pair.vip_port, api_port=a.api_port, pooler="session", schema=SCHEMA,
                       workers=a.workers, pool_size=a.pool_size)
    server = Server(cfg, out / "server.log")
    report: dict = {"run": name, "mode": a.mode, "lag": a.lag, "writers": a.writers, "workers": a.workers,
                    "pool_size": a.pool_size, "warmup": a.warmup, "after": a.after}
    try:
        server.start(ready_within=90)
        erase_uris = seed(cfg.base, a.erase_docs)
        t_zero = time.monotonic()
        load = Load(cfg.base, a.writers, erase_uris, t_zero, a.erase_interval)
        load.start()
        time.sleep(a.warmup)
        if a.lag:
            pair.isolate("standby")
            report["t_isolated"] = time.monotonic() - t_zero
            time.sleep(a.lag)
        t_kill_sent = time.monotonic() - t_zero
        pair.kill("primary")
        t_kill = time.monotonic() - t_zero  # the kill has landed: `docker compose kill` returned
        if a.lag:
            pair.reconnect("standby")
        promote_s = pair.promote("standby")
        t_promoted = time.monotonic() - t_zero
        reset = vip.repoint(pair.addr("standby"), cut=True)
        t_repoint = time.monotonic() - t_zero
        time.sleep(a.after)
        load.finish()
        report.update(t_kill_sent=t_kill_sent, t_kill=t_kill, promote_seconds=promote_s, t_promoted=t_promoted, t_repoint=t_repoint,
                      vip_sockets_reset=reset)
        calls = sorted(load.calls, key=lambda c: c["t0"])
        report.update(analyse(calls, t_kill, t_repoint, pair))
        (out / "calls.jsonl").write_text("".join(json.dumps(c) + "\n" for c in calls))
        log = (out / "server.log").read_text(errors="replace")
        report["server_saw_new_incarnation"] = "is a new incarnation" in log
    finally:
        server.stop()
        vip.close()
        pair.down()
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def analyse(calls: list[dict], t_kill: float, t_repoint: float, pair: Pair) -> dict:
    writes = [c for c in calls if c["kind"] == "write"]
    erases = [c for c in calls if c["kind"] == "erase"]
    acked = [c for c in writes if c["status"] == "200" and c["id"]]
    failed = [c for c in writes if c["status"] != "200"]
    with pair.connect("standby") as conn:  # the promoted node, directly
        assert not conn.execute("SELECT pg_is_in_recovery()").fetchone()[0], "the standby wasn't promoted"
        conn.execute("SELECT set_config('search_path', %s, false)", (SCHEMA,))
        have = {r[0] for r in conn.execute("SELECT id FROM records WHERE id = ANY(%s)",
                                           ([c["id"] for c in acked],))}
        failed_uris = [c["key"] for c in failed]
        committed_failed = conn.execute("SELECT count(*) FROM records WHERE uri = ANY(%s)",
                                        (failed_uris,)).fetchone()[0]
        acked_erasures = [c for c in erases if c["status"] == "200"]
        resurrected = [r[0] for r in conn.execute(
            "SELECT DISTINCT uri FROM records WHERE uri = ANY(%s) AND status <> 'erased'",
            ([c["key"] for c in acked_erasures],))]
        forks = conn.execute("SELECT count(*) FROM events WHERE op = 'feed_fork'").fetchone()[0]
        sync_names = conn.execute("SHOW synchronous_standby_names").fetchone()[0]
    lost = [c for c in acked if c["id"] not in have]
    after_kill = [c for c in acked if c["t0"] >= t_kill]
    after_repoint = [c for c in acked if c["t0"] >= t_repoint]
    statuses: dict[str, int] = {}
    for c in failed + [e for e in erases if e["status"] != "200"]:
        k = f'{c["kind"]} {c["status"]}'
        statuses[k] = statuses.get(k, 0) + 1
    lost_last = max((c["t1"] for c in lost), default=None)
    return {
        "writes": len(writes), "writes_acked": len(acked), "writes_failed": len(failed),
        "writes_failed_but_committed": committed_failed,
        "erasures": len(erases), "erasures_acked": len(acked_erasures),
        "erasures_acked_after_kill": sum(1 for c in acked_erasures if c["t0"] >= t_kill),
        "acked_in_last_second_before_kill": sum(1 for c in acked if t_kill - 1 <= c["t1"] < t_kill),
        "lost_writes": len(lost), "lost_erasures": len(resurrected),
        "lost_writes_acked_before_kill_seconds": (round(t_kill - min(c["t1"] for c in lost), 3) if lost else None),
        "lost_last_ack_relative_to_kill": (round(lost_last - t_kill, 3) if lost else None),
        "first_success_after_kill": (round(min(c["t1"] for c in after_kill) - t_kill, 3) if after_kill else None),
        "first_success_after_repoint": (round(min(c["t1"] for c in after_repoint) - t_repoint, 3)
                                        if after_repoint else None),
        "failed_by_answer": statuses,
        "feed_forks_on_new_primary": forks,
        "new_primary_synchronous_standby_names": sync_names,
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--mode", choices=("sync", "async"), default="sync")
    ap.add_argument("--lag", type=float, default=0.0, help="async only: cut the standby off this many seconds first")
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--pool-size", type=int, default=4)
    ap.add_argument("--erase-docs", type=int, default=600)
    ap.add_argument("--erase-interval", type=float, default=0.03, help="seconds between one erasure and the next")
    ap.add_argument("--warmup", type=float, default=8.0)
    ap.add_argument("--after", type=float, default=12.0)
    ap.add_argument("--project", default=PROJECT)
    ap.add_argument("--port-base", type=int, default=PORT_BASE)
    ap.add_argument("--api-port", type=int, default=PORT_BASE + 5)
    ap.add_argument("--subnet", default=SUBNET)
    ap.add_argument("--out", default="bench/runs/failover")
    a = ap.parse_args(argv)
    if a.lag and a.mode != "async":
        ap.error("--lag is for --mode async: a synchronous primary's commits wait while its standby is cut off")
    label = a.mode + (f"-lag{a.lag:g}" if a.lag else "")
    reports = [run_once(a, f"{label}-{i + 1}") for i in range(a.runs)]
    keys = ("writes_acked", "lost_writes", "erasures_acked", "lost_erasures", "writes_failed",
            "writes_failed_but_committed", "promote_seconds", "first_success_after_kill",
            "first_success_after_repoint", "feed_forks_on_new_primary", "failed_by_answer")
    for r in reports:
        print(json.dumps({"run": r["run"], **{k: r.get(k) for k in keys}}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
