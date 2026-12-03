"""The randomized run (M5-46 piece 1): the `erasure` workload under connection cuts at seeded times, checked E0 to E6.

    python -m bench.faults.stack up --prefix m546
    python -m bench.faults.erasure_cut --pg 127.0.0.1:56201 --bouncer 127.0.0.1:56202 --pooler transaction \
        --seed 11 [--docs 40 --chunks 300 --duration 90] [--plant NAME] [--out DIR]

Two erasers erase documents by URI in a seeded order, each document retried once after an `info` (as `Retry-After`
invites, once the documents still queued are taken; a `fail` is definite: no retry); a quarter of the documents (`--twins`) are given to both erasers at once. Five readers read
every path E4 names (`workload.next_read`), mostly the documents erased in the last three seconds. The nemesis resets
every live connection between the API and PgBouncer at the seeded schedule's times (`nemesis.schedule`, gaps drawn
from `--cut-min` to `--cut-max`). The faults end when the erasers have taken every document or at `--duration`;
then the nemesis heals and every document no erase answered `ok` or a definite `fail` for is erased once more, uncut (`Run.settle`, each until it
is settled, within a generous cap), readers reading on for a second; then `workload.final_state` reads every per-record table, `verify_erasure` checks each `ok`
certificate and `checker.check` reports E0 to E6 into `report.json` (`report.py`). Exit status 1 on a violation, 2 if
the run couldn't be made (the server, the stack). E1 is also checked on a snapshot taken before the settling erases
(`before_settling`), where a tear a later erase repairs is still to be seen. A held plant's run (`HELD_PLANTS`:
`erase_vectors_first`) holds the plant's window open until a cut lands, so every erase under the faults tears.

The seed fixes the data, the erase order, the readers' choices and the fault schedule; the threads' interleaving is
not fixed, so a seed is a reproducible workload and fault plan, not a reproducible history (the design's "Replay":
`--repeat N` runs the seed N times and counts the runs with a violation, its reproduction rate)."""

from __future__ import annotations

import argparse
import collections
import json
import random
import threading
import time
from pathlib import Path

from bench.faults import checker, report, workload
from bench.faults.history import History
from bench.faults.nemesis import schedule
from bench.faults.runner import Harness, Options, add_stack_args

READERS = 5
ERASERS = 2

# A plant whose damage only a cut leaves and any later erase of the document repairs (`erase_vectors_first`: the real
# erasure takes the vectors the side transaction took, and the rest), with the seconds its window is held open at most:
# its run holds the window until a cut lands (`plants/sitecustomize.py`), so every erase under the faults tears its
# document, and lets it go once the faults are over (the harness's calm marker), so the settling erases run as in any
# run. The tears are seen by E1's read before settling (`Run.before`); the read after, once the settling erases made
# each torn document whole, sees none (the nightly's first run on main, 2026-11-30, read only after: 22 documents
# torn, all 22 settled, no violation). The hold is longer than any gap between two cuts (`--cut-max`), so a cut always
# lands in it, and shorter than the request timeout (`run_once` refuses a run where either isn't so).
HELD_PLANTS = {"erase_vectors_first": 5.0}


class Run:
    def __init__(self, hx: Harness, wl: workload.ErasureWorkload, rng: random.Random, twins: float,
                 seed: int):
        self.hx, self.wl, self.rng, self.twins, self.seed = hx, wl, rng, twins, seed
        self.before: tuple[dict, int] | None = None  # the state read before settling, and when (monotonic ns)
        self.stop = threading.Event()
        self.calm = threading.Event()  # the faults are over: the nemesis healed, no cut after it
        self.settled: list[dict] = []    # each settling erase: its document, outcome and seconds
        self.not_settled: list[str] = []  # documents still unsettled at the cap, or after SETTLE_TRIES erases
        self.erased: set[str] = set()   # the documents an erase answered `ok` or `fail` for (done either way)
        self.queue = list(reversed(wl.erase_order(rng)))  # popped from the end: the seeded order
        self.qlock = threading.Lock()
        self.twin: list[str] = []
        self.retried: set[str] = set()
        self.recent: collections.deque = collections.deque(maxlen=64)  # (doc, invoked at)
        self.committed_at = 0  # monotonic ns of the last eraser's `ok` that listed records (a lull waits for one)
        self.lulls: list[dict] = []

    def recent_docs(self) -> list[str]:
        now = time.monotonic()
        return [u for u, t in list(self.recent) if now - t < workload.RECENT_SECONDS]

    def _next_erase(self) -> str | None:
        with self.qlock:
            if self.twin:  # the other eraser's document, taken while its erasure is in flight
                return self.twin.pop()
            if not self.queue:
                return None
            uri = self.queue.pop()
            if self.rng.random() < self.twins:
                self.twin.append(uri)
            return uri

    def eraser(self, name: str) -> None:
        with self.hx.client() as c:
            while not self.calm.is_set() and (uri := self._next_erase()) is not None:
                self.recent.append((uri, time.monotonic()))
                op = c.erase(name, uri)
                if op.type == "ok" and (getattr(op, "result", None) or {}).get("records"):
                    self.committed_at = time.monotonic_ns()
                if op.type in ("ok", "fail"):  # a `fail` is definite: never erased again, here or settling
                    with self.qlock:
                        self.erased.add(uri)
                if op.type == "info":
                    with self.qlock:
                        if uri not in self.retried:
                            self.retried.add(uri)
                            self.queue.insert(0, uri)  # once, after the documents still queued (the prototype's)
                time.sleep(self.rng.uniform(0, 0.02))

    def reader(self, name: str, seed: int) -> None:
        rng = random.Random(seed)
        with self.hx.client() as c:
            while not self.stop.is_set():
                spec = self.wl.next_read(rng, self.recent_docs())
                c.read(name, spec.pop("f"), spec.pop("doc"), **spec)

    LULL_CAP = 15.0  # the longest a lull is held past its planned end waiting for a commit: a request's timeout

    def faults(self, plan: list[tuple[float, str]], t0: float) -> None:
        """The plan's faults at their offsets. A lull (`nemesis.schedule`'s `"lull"` entry, where it begins) is held
        open past its planned end until an erasure commits in it (an eraser's `ok` that listed records), within
        LULL_CAP, so every lull has a commit under the cuts whatever an erasure takes on the machine (1.5 to 3 s of
        quiet gave 2 to 7 a run on a loaded host, where uncut erasures took up to 3 s); later faults move by what it
        was held. Each lull's planned and held seconds and whether a commit ended it are in `lulls`."""
        shift, lull = 0.0, None
        for offset, kind in plan:
            if kind == "lull":
                lull = (offset, time.monotonic_ns())
                continue
            if self.calm.wait(max(0.0, t0 + shift + offset - time.monotonic())):
                return
            if lull is not None:
                held = time.monotonic()
                while self.committed_at <= lull[1] and time.monotonic() - held < self.LULL_CAP:
                    if self.calm.wait(0.05):
                        return
                extra = time.monotonic() - held
                shift += extra
                self.lulls.append({"planned": round(offset - lull[0], 3), "held": round(extra, 3),
                                   "commit": self.committed_at > lull[1]})
                lull = None
            self.hx.nemesis.start(kind)

    SETTLE_TRIES = 5  # a settling erase answered `info` (a pool timeout, a 503 under the readers' load) is retried
    # each settling erase's request timeout, at least: 7 times CI's slowest (4.2 s); the short run's cap is then 300 s a
    # mode, both modes and the cases' 3 minutes under the job's 15
    SETTLE_TIMEOUT = 30.0

    def settle_timeout(self) -> float:
        return max(self.hx.opts.timeout, self.SETTLE_TIMEOUT)

    def settle(self, deadline: float) -> None:
        """After the faults: erase once more, uncut, every document no erase answered `ok` (or a definite `fail`) for
        (each a retry the API's `info` or `Retry-After` invites, or one the cut phase never reached), each until it is
        settled (`ok` or `fail`, up to SETTLE_TRIES erases, each with a request timeout of SETTLE_TIMEOUT or more), within
        the hard cap `deadline` (that timeout a document). So the run always has
        erasures that completed: under cuts at every gap a slow runner's erase (about 0.8 s on CI, up to 1.2 s under
        load) can outlast every gap of a short schedule, and then no erase completes at all and E1 to E6 check
        nothing done (#200's first fault-histories job: 24 erases, every one cut). The cap is generous, not a budget:
        uncut, with the five readers reading the document being erased, a CI runner's erase took 1.5 to 4.2 s, and a
        cap of the run's `--duration` (20 s) left 3 of 10 documents intact (main's run 41694542173). The cut phase's
        histories are unchanged; these erases go after the `heal` in the history, checked E0 to E6 like every
        other."""
        with self.hx.client(timeout=self.settle_timeout()) as c:
            for uri in self.wl.data["docs"]:
                for _ in range(self.SETTLE_TRIES):
                    if uri in self.erased or time.monotonic() >= deadline:
                        break
                    self.recent.append((uri, time.monotonic()))
                    began = time.monotonic()
                    op = c.erase("settler", uri)
                    self.settled.append({"doc": uri, "type": op.type, "seconds": round(time.monotonic() - began, 2),
                                         "note": (getattr(op, "note", "") or "")[:120] if op.type != "ok" else ""})
                    if op.type in ("ok", "fail"):
                        self.erased.add(uri)
        self.not_settled = [u for u in self.wl.data["docs"] if u not in self.erased]
        if self.not_settled:
            print(f"NOT SETTLED: {', '.join(self.not_settled)}; their settling erases: "
                  f"{[x for x in self.settled if x['doc'] in self.not_settled]}", flush=True)

    def go(self, duration: float, cut_min: float, cut_max: float,
           lull: tuple[int, float, float] | None = None) -> list[tuple[float, str]]:
        plan = schedule(self.seed * 1000, duration, cut_min, cut_max, lull=lull)
        erasers = [threading.Thread(target=self.eraser, args=(f"eraser-{i}",), name=f"eraser-{i}")
                   for i in range(ERASERS)]
        readers = [threading.Thread(target=self.reader, args=(f"reader-{i}", self.seed * 100 + i), daemon=True,
                                    name=f"reader-{i}") for i in range(READERS)]
        t0 = time.monotonic()
        nem = threading.Thread(target=self.faults, args=(plan, t0), daemon=True, name="nemesis")
        for t in (*erasers, *readers, nem):
            t.start()
        deadline = t0 + duration
        for t in erasers:
            t.join(max(0.0, deadline - time.monotonic()))
        self.calm.set()
        nem.join(5)  # a cut between its wait ending and `start` would land after the heal
        self.hx.mark_calm()  # a held plant lets its window go: no cut is coming
        self.hx.nemesis.heal()
        for t in erasers:  # they stop at `calm`; an erase in flight ends uncut, before the settling erases
            t.join(self.hx.opts.timeout + 5)
        # E1 before settling: a tear a later erase repairs (a settling one here; a client's retry in the field) is seen
        # only now. Every eraser has stopped; an erase a client gave up on may still commit, which a single snapshot
        # sees whole or not at all.
        at = time.monotonic_ns()
        self.before = (self.hx.snapshot(), at)
        # The cap: every document's erase at its full timeout, which no healthy run comes near; never --duration.
        self.settle(time.monotonic() + len(self.wl.data["docs"]) * self.settle_timeout())
        time.sleep(1.0)  # readers keep reading the last erasures for a moment
        self.stop.set()
        for t in readers:
            t.join(self.hx.opts.timeout + 5)
        return plan


def before_settling(h: History, data: dict, st: dict, at: int) -> tuple[list, dict]:
    """E1 on the state read before settling, against the operations completed before it (an `ok` answered later, a
    settling erase's, didn't apply in that state), each violation's detail marked as from that read."""
    early = History(ops=[o for o in h.ops if o.complete is not None and o.complete <= at])
    found, tally = checker.check(early, data, st, None, invariants={"E1": checker.e1_all_or_nothing})
    for v in found:
        v.detail = f"before settling: {v.detail}"
    return found, tally


def run_once(a, seed: int, out: Path) -> dict:
    held = HELD_PLANTS.get(a.plant)
    lull = (a.lull_every, a.lull_min, a.lull_max) if a.lull_every else None
    if held is not None and lull is not None:  # a lull waits for a commit, the held plant for a cut: each outwaits the other
        raise SystemExit(f"the plant {a.plant} holds its window open until a cut, and --lull-every {a.lull_every} holds "
                         "a lull open until an erasure commits: every lull would wait out the plant's hold. Run the "
                         "plant without --lull-every")
    if held is not None and not a.cut_max < held < a.timeout:
        raise SystemExit(f"the plant {a.plant} holds its window up to {held:g} s: --cut-max ({a.cut_max:g}) below it "
                         f"and --timeout ({a.timeout:g}) above, so a cut lands in it and the request outlasts it")
    opts = Options(pg=a.pg, bouncer=a.bouncer, pooler=a.pooler, proxy_port=a.proxy_port, api_port=a.api_port,
                   timeout=a.timeout, plant=a.plant, plant_hold=held, containers=a.containers)
    wl = workload.ErasureWorkload(a.docs, a.chunks, colliding=not a.fixed_width)
    rng = random.Random(seed)
    t0 = time.time()
    with Harness(opts, f"m546_fault_{seed}_{a.pooler[0]}", wl, rng, out) as hx:
        print(f"setup: {a.docs} documents, {len(wl.data['records'])} records in {time.time() - t0:.1f} s", flush=True)
        run = Run(hx, wl, rng, a.twins, seed)
        plan = run.go(a.duration, a.cut_min, a.cut_max, lull)
    before, before_tally = before_settling(hx.h, wl.data, *run.before)
    after, tally, st = hx.finish()
    violations = before + after
    meta = {"runner": "erasure_cut", "seed": seed, "pooler": a.pooler, "plant": a.plant, "docs": a.docs,
            "chunks": a.chunks, "colliding": not a.fixed_width, "duration": a.duration, "twins": a.twins,
            "cut_min": a.cut_min, "cut_max": a.cut_max, "lull": list(lull) if lull else None, "commit": report.commit(),
            "seconds": round(time.time() - t0, 1)}
    rep = report.build(meta, hx.h, wl.data, st, violations, tally,
                       {"planned_faults": sum(1 for _, k in plan if k != "lull"), "lulls": run.lulls, "proxy": {"cuts": hx.proxy.cuts,
                                                               "connections": hx.proxy.accepted},
                        "pool_waits": hx.pool_waits(), "pooler_pool": hx.pooler_pool(),
                        "settle": {"erases": run.settled, "not_settled": run.not_settled},
                        "e1_reads": {"before_settle": {"violations": len(before), "documents": before_tally},
                                     "after_settle": {"violations": sum(v.invariant == "E1" for v in after),
                                                      "documents": tally}}})
    report.write(out, rep, hx.h, hx.logs())
    print(report.headline(rep) + f"; pooler pool {rep['pooler_pool']}; pool waits {rep['pool_waits']}", flush=True)
    for v in rep["violations"][:5]:
        print("VIOLATION", v["invariant"], v["doc"], v["detail"][:300])
    return rep


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    add_stack_args(ap)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--repeat", type=int, default=1, help="run the seed this many times (its reproduction rate)")
    ap.add_argument("--docs", type=int, default=40)
    ap.add_argument("--chunks", type=int, default=300)
    ap.add_argument("--twins", type=float, default=0.25, help="the share of documents both erasers take at once")
    ap.add_argument("--duration", type=float, default=60, help="the longest a run goes on, seconds")
    ap.add_argument("--cut-min", type=float, default=0.05, help="the shortest gap between two cuts, seconds")
    ap.add_argument("--cut-max", type=float, default=0.4, help="the longest gap between two cuts, seconds")
    ap.add_argument("--lull-every", type=int, default=0,
                    help="every Nth gap a lull, a quiet spell longer than an erasure (nemesis.schedule); 0: none")
    ap.add_argument("--lull-min", type=float, default=1.5, help="the shortest lull, seconds")
    ap.add_argument("--lull-max", type=float, default=3.0, help="the longest lull, seconds")
    ap.add_argument("--timeout", type=float, default=15, help="each request's client timeout, seconds")
    ap.add_argument("--plant", default="", help="a planted bug from plants/sitecustomize.py")
    ap.add_argument("--fixed-width", action="store_true",
                    help="fixed-width URIs (doc://fault-0000) in place of the prefix-colliding default")
    ap.add_argument("--out", default="", help="the run's directory (default bench/runs/faults-<time>-seed<N>)")
    return ap


def main(argv=None) -> int:
    a = parser().parse_args(argv)
    workload.check_tables_classified()
    base = Path(a.out or f"bench/runs/faults-{time.strftime('%Y%m%d-%H%M%S')}-seed{a.seed}"
                         f"{'-' + a.plant if a.plant else ''}")
    failed = 0
    for i in range(a.repeat):
        out = base if a.repeat == 1 else base / f"repeat-{i + 1}"
        rep = run_once(a, a.seed, out)
        failed += bool(rep["violations_by_invariant"])
    if a.repeat > 1:
        print(json.dumps({"seed": a.seed, "repeat": a.repeat, "runs_with_a_violation": failed}))
    print(f"history and report in {base}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
