"""Audit-chain throughput: writes/s with the Enterprise hash chain on and off.

    python -m bench.chain [--writers 1 4 16 32] [--seconds 20] [--rounds 3] [--preload 20000] [--drain-timeout 200]
                          [--out bench/results-chain.json]

Until 0.6 the chain assigned each event's hash in a BEFORE INSERT trigger under one row lock held until commit,
which serialised every writing transaction in a schema, its commit's WAL flush included: 31% of the unchained
rate at 16 writers on a laptop (2026-10-03). Events are now chained after they
commit, by the server's chainer (batched chaining), which this benchmark runs beside the writers and
whose lag it reports. The target: with the chain on, at least 80% of the unchained write rate at 16
concurrent writers on the reference hardware.

Two schemas are loaded alike (`--preload` chunks by COPY, so the indexes have some depth); the Enterprise
chain is installed in one. Each writer is a process on its own connection, writing as an app ingesting one
document part at a time: a chunk, then its embedding (two transactions, two chained events; what
bench.api_load's write does through the API). A batch shape follows: derive_many with 50 chunks and their
embeddings per call (one transaction, one event). For each writer count the two schemas alternate for
`--rounds` rounds (off then on, then on then off, ...), so drift on the machine falls on both; the result
is each side's median and the median of the rounds' ratios, with every round's pair kept. The chain is verified
at the end (`receipt-ee verify-log`'s check), so a fast chain is also a correct one. Writes `--out` (JSON).

The wait from commit to chained is measured on a sample of events (`DelaySampler`), and the wait for the chainer to
clear what the writers left has a deadline (`--drain-timeout`, 10 rounds' length by default): a round past it records
`chain_drain_timeout` and the run goes on (roadmap P22, CQ-5: the drain hung 95 minutes on a chainer that never
visited the schema, and the sampler that read every unchained event's ID cost the chained side a third of a core).

A write over `--slow-ms` (100 ms) is recorded, so a stall is named rather than guessed at (roadmap M4-61, P31, DX-1: about
215 ms on one write in most rounds): when, which backend, the statement that took it (each statement's round trip is
timed, the transaction's COMMIT too) and the time outside every statement, with what `pg_stat_activity` showed that
backend waiting on then (`bench.dbwatch.StallWatch`, every `--watch-ms`); `pg_stat_bgwriter`'s and
`pg_stat_checkpointer`'s counts around each round; and the writers' sessions log a statement or a lock wait over
100 ms in the server's log, which `bench/run-all.sh` keeps as `chain-postgres.log`. `--force-stall-ms` locks `records`
for that long halfway through each round, to check the record names a stall (a laptop check, not a figure).
"""

import argparse
import json
import multiprocessing as mp
import queue
import statistics
import time
import uuid
from pathlib import Path

import numpy as np

from receiptdb import Ledger
from receiptdb.ledger import record_id

from . import dbwatch
from .bench import MODEL, Data, bulk_load, pct
from .harness import preflight, run_lock

OFF, ON = "receipt_bench_chain_off", "receipt_bench_chain_on"
OUT = Path(__file__).parent / "results-chain.json"
BATCH = 50
TARGET = 0.8  # the audit chain's design target
TICK = 0.25          # the sampler's interval, seconds
SAMPLE_TAKE = 100    # new events the delay sample takes a tick, at most
SAMPLE_CAP = 1_000   # events it follows at once, at most
WAIT = 1.0           # how often measure checks that the writers it waits for still run, seconds
APP = "receipt-bench-chain"  # the writers' application_name, which StallWatch follows


def writer(schema: str, shape: str, seconds: float, seed: int, ready, go, results, slow_ms: float = dbwatch.SLOW_MS) -> None:
    """One writer: connect, wait for the others, then write for `seconds`. Reports chunks written, the latency of
    each write (a chunk and its embedding, or one batch), the writes over `slow_ms` (`dbwatch.WriteTimer`) and
    whether its session logs slow statements (None) or why not."""
    led = Ledger.connect(schema=schema)
    led.conn.execute(f"SET application_name = '{APP}'")
    slow_log = dbwatch.log_slow_statements(led.conn)
    data = Data("clustered", 384, np.random.default_rng(seed))
    vecs = data.sample(4096)
    src = led.put_source(f"chain bench {uuid.uuid4()}", f"bench://chain/{uuid.uuid4()}",
                         {"trust": "verified", "license": "internal", "readers": ["group:a"]})
    timer = dbwatch.WriteTimer(led.conn, slow_ms)
    ready.release()
    go.wait()
    chunks, lat, i = 0, [], 0
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        timer.start()
        if shape == "chunk":
            cid = led.derive("chunk", f"chunk {uuid.uuid4()}", [src], "bench:split@1")
            led.put_embedding(cid, vecs[i % len(vecs)].tolist(), MODEL)
            n = 1
        else:
            items = []
            for j in range(BATCH):
                text = f"batch chunk {uuid.uuid4()}"
                cid = record_id("chunk", text, [src], "bench:split@1", None)
                items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"})
                items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                              "embedding": vecs[(i + j) % len(vecs)].tolist(), "embedding_model": MODEL})
            led.derive_many(items)
            n = BATCH
        lat.append(timer.stop())
        chunks += n
        i += n
    led.close()
    results.put((chunks, lat, timer.report(), slow_log))


def force_stall(schema: str, go, after: float, ms: float) -> None:
    """`--force-stall-ms`: `after` seconds into the round, hold `records` in SHARE mode for `ms`, so every writer's next
    insert waits on the lock (a stall the record must name: its INSERT, `Lock:relation`)."""
    go.wait()
    time.sleep(after)
    led = Ledger.connect(schema=schema)
    with led.conn.transaction():
        led.conn.execute("LOCK TABLE records IN SHARE MODE")
        time.sleep(ms / 1000)
    led.close()



class DelaySampler:
    """How long events wait between becoming visible (committed) and being chained, on a sample: each `tick` takes
    up to `take` events committed and unchained since the last tick (above the highest event ID it saw then), follows
    at most `cap` at once, and counts an event's wait from the tick that first saw it to the tick that sees it chained
    (to a tick's resolution). Both reads go by the primary key, so a tick costs the same whatever the backlog; reading
    every unchained event's ID each tick cost 40-74 ms a call at 16 writers on the servers (CQ-5). An event committed
    after a higher ID was seen (a longer transaction) isn't sampled: the chainer appends in the feed's order, which is
    commit order, so its wait is like the others'."""

    def __init__(self, ledger: Ledger, take: int = SAMPLE_TAKE, cap: int = SAMPLE_CAP):
        from receiptdb_ee import audit_chain

        self.led, self.take, self.cap, self.unchained = ledger, take, cap, audit_chain.UNCHAINED
        self.after = ledger.conn.execute("SELECT coalesce(max(id), 0) AS m FROM events").fetchone()["m"]
        self.seen: dict[int, float] = {}  # event ID -> the tick that first saw it committed and unchained
        self.delays: list[float] = []     # seen until chained

    def tick(self, now: float) -> None:
        if self.seen:
            waiting = {r["id"] for r in self.led.conn.execute(
                f"SELECT id FROM events WHERE id = ANY(%s) AND {self.unchained}", (list(self.seen),))}
            for rid in [r for r in self.seen if r not in waiting]:
                self.delays.append(now - self.seen.pop(rid))
        room = min(self.take, self.cap - len(self.seen))
        # One statement, one snapshot: the IDs taken and the highest ID, so the next tick starts where this one saw.
        got = self.led.conn.execute(
            f"""SELECT (SELECT coalesce(max(id), %(after)s) FROM events) AS top,
                       ARRAY(SELECT id FROM events WHERE id > %(after)s AND {self.unchained} ORDER BY id LIMIT %(room)s) AS ids""",
            {"after": self.after, "room": max(room, 0)}).fetchone()
        for rid in got["ids"]:
            self.seen[rid] = now
        self.after = got["top"]


def drain(watch: Ledger, timeout: float) -> dict:
    """Wait for the chainer to clear what the writers left, up to `timeout` seconds: how long it took, and whether the
    deadline passed first (`chain_drain_timeout`, with the events still waiting), so a chainer that stalls or never
    visits the schema ends the round instead of the run."""
    from receiptdb_ee import audit_chain

    t = time.perf_counter()
    while left := audit_chain.pending(watch)["events"]:
        if time.perf_counter() - t >= timeout:
            return {"chain_drain_s": round(time.perf_counter() - t, 2), "chain_drain_timeout": True, "chain_drain_left": left}
        time.sleep(TICK)  # a call costs 15-18 ms at the servers' backlog: every 50 ms was a fifth of a core (CV-1)
    return {"chain_drain_s": round(time.perf_counter() - t, 2), "chain_drain_timeout": False, "chain_drain_left": 0}


def check_writers(procs: list, waiting_for: str) -> None:
    """Raise if a writer has exited without reporting (its connection or a write failed; its traceback is in the step's
    log), so a dead writer fails the step, and run-all.sh goes on to the next, instead of `measure` waiting for it (CV-3).
    A writer exits 0 only after it has reported."""
    for k, p in enumerate(procs):
        if p.exitcode not in (None, 0):
            raise RuntimeError(f"chain bench: writer {k} exited with {p.exitcode} before {waiting_for}")


def measure(schema: str, shape: str, writers: int, seconds: float, interval: float, drain_timeout: float,
            slow_ms: float = dbwatch.SLOW_MS, watch_s: float = dbwatch.WATCH_S, force_stall_ms: float = 0) -> dict:
    """The writers' rate and latency, and each write over `slow_ms` with what its backend waited on (`StallWatch`
    every `watch_s` seconds, both schemas alike; 0: off) and the checkpoint counts around the round (P31).
    With the chain (`ON`), the server's chainer runs beside them every `interval`
    seconds, as in production, and how far behind it falls is sampled every quarter second: the age of the oldest
    event not chained yet (an event is tamper-evident once chained; the age counts from its transaction's start), how
    long a sample of events waited between becoming visible and being chained (`DelaySampler`), and how many wait;
    then how long the chainer takes to clear what is left once the writers stop, up to `drain_timeout` seconds."""
    import threading

    ctx = mp.get_context("spawn")
    ready, go, results = ctx.Semaphore(0), ctx.Event(), ctx.Queue()
    procs = [ctx.Process(target=writer, args=(schema, shape, seconds, 1000 * writers + k, ready, go, results, slow_ms))
             for k in range(writers)]
    chainer, sampler, samples, sampling = None, None, [], threading.Event()
    stats = stall = stall_force = None
    try:
        for p in procs:
            p.start()
        ready_n = 0
        while ready_n < len(procs):
            if ready.acquire(timeout=WAIT):
                ready_n += 1
            else:
                check_writers(procs, "it was ready")
        if schema == ON:
            from receiptdb_ee import audit_chain

            audit_chain.catch_up(watch := Ledger.connect(schema=ON))
            chainer = audit_chain.Chainer(None, ON, lambda conn: [(ON, ON)], interval)  # (tenant name, schema)
            chainer.start()

            delays = DelaySampler(watch)

            def sample():
                while not sampling.wait(TICK):
                    samples.append(audit_chain.pending(watch))
                    delays.tick(time.perf_counter())
            sampler = threading.Thread(target=sample, daemon=True)
            sampler.start()
        stats = Ledger.connect(schema=schema)
        before = dbwatch.checkpoint_counts(stats.conn)
        stall = dbwatch.StallWatch(Ledger.connect(schema=schema).conn, APP, watch_s).start() if watch_s else None
        if force_stall_ms:
            stall_force = threading.Thread(target=force_stall, args=(schema, go, seconds / 2, force_stall_ms), daemon=True)
            stall_force.start()
        go.set()
        out = []
        while len(out) < len(procs):
            try:
                out.append(results.get(timeout=WAIT))
            except queue.Empty:
                check_writers(procs, "it reported")
    except BaseException:
        # The other writers would wait on `go` for ever, and the interpreter joins its child processes at exit.
        for p in procs:
            if p.is_alive():
                p.terminate()
        if stall is not None:
            stall.stop()
            stall.conn.close()
        if stats is not None:
            stats.close()
        if chainer is not None:
            sampling.set()
            if sampler is not None:
                sampler.join()  # before `watch` closes under it, as on the normal path
            chainer.stop()
            watch.close()
        raise
    for p in procs:
        p.join()
    if stall is not None:
        stall.stop()
        stall.conn.close()
    if stall_force is not None:
        stall_force.join()
    counts = dbwatch.counts_delta(before, dbwatch.checkpoint_counts(stats.conn))
    stats.close()
    chunks = sum(c for c, *_ in out)
    lat = [x * 1000 for _, ls, *_ in out for x in ls]
    slow = sorted((w for *_, report, _ in out for w in report["slow"]), key=lambda w: w["at"])
    refused = next((why for *_, why in out if why), None)
    got = {"chunks_per_s": round(chunks / seconds, 1),
           "write_p50_ms": round(pct(lat, 50), 2), "write_p99_ms": round(pct(lat, 99), 2), "write_max_ms": round(max(lat), 2),
           # P31: every write over slow_ms counted; the slowest KEEP a writer named, with what its backend waited on
           "slow_writes": sum(report["slow_n"] for *_, report, _ in out),
           "slow": dbwatch.attribute(slow, stall.samples if stall else []),
           "watch_reads": stall.reads if stall else 0, **({"watch_error": stall.error} if stall and stall.error else {}),
           "slow_log": "on" if refused is None else f"not set: {refused}",
           "checkpoints": counts, **({"forced_stall_ms": force_stall_ms} if force_stall_ms else {})}
    if chainer is not None:
        sampling.set()
        sampler.join()
        drained = drain(watch, drain_timeout)
        chainer.stop()
        if drained["chain_drain_timeout"]:
            print(f"chain drain: {drained['chain_drain_left']} events still unchained after {drain_timeout} s; "
                  "the round is recorded with chain_drain_timeout and the run goes on", flush=True)
        lags = [x["oldest_seconds"] for x in samples]
        # Two measures of how far behind the chain is. `chain_lag_*` is what receiptdb_chain_lag_seconds reports: the age
        # of the oldest unchained event, counted from its transaction's start, so a long write transaction is in it.
        # `chain_delay_*` is from when the event became visible (committed) to when it was chained: the chainer's own, over
        # the `chain_delay_sampled` events the sampler followed to their chaining.
        d = delays.delays
        got.update(chain_lag_p50_s=round(pct(lags, 50), 2) if lags else None,
                   chain_lag_max_s=round(max(lags), 2) if lags else None,
                   chain_delay_p99_s=round(pct(d, 99), 2) if d else None,
                   chain_delay_max_s=round(max(d), 2) if d else None,
                   chain_delay_sampled=len(d),
                   chain_pending_max=max((x["events"] for x in samples), default=0), **drained)
        watch.close()
    return got


def chainer_capacity(led: Ledger, n: int = 50_000) -> dict:
    """How fast one chainer appends with no writers beside it: `n` events written at once, then chained, timed. A
    write rate above it would leave the chain further behind for as long as it lasted."""
    from receiptdb_ee import audit_chain

    audit_chain.catch_up(led)
    led.conn.execute("""INSERT INTO events (op, record_id, detail)
                        SELECT 'derive', 'bench-' || g, jsonb_build_object('uri', 'bench://chain/' || g) FROM generate_series(1, %s) g""",
                     (n,))
    t = time.perf_counter()
    done = audit_chain.catch_up(led)
    seconds = time.perf_counter() - t
    return {"events": done, "seconds": round(seconds, 2), "events_per_s": round(done / seconds)}


def chain_state(led: Ledger) -> dict:
    from receiptdb_ee import audit_chain

    report = audit_chain.verify(led)
    return {"ok": report.ok, "events_checked": report.events_checked, "problem": report.problem}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--writers", type=int, nargs="+", default=[1, 4, 16, 32])
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--preload", type=int, default=20_000)
    ap.add_argument("--shapes", nargs="+", default=["chunk", "batch"], choices=["chunk", "batch"])
    ap.add_argument("--chain-interval", type=float, default=1.0, help="the chainer's interval (RECEIPTDB_CHAIN_INTERVAL)")
    ap.add_argument("--drain-timeout", type=float, help="seconds the chainer has to clear a round's backlog (default 10 rounds' length)")
    ap.add_argument("--slow-ms", type=float, default=dbwatch.SLOW_MS, help="a write at least this long is recorded and named")
    ap.add_argument("--watch-ms", type=float, default=dbwatch.WATCH_S * 1000,
                    help="how often the writers' backends are read from pg_stat_activity (0: not at all)")
    ap.add_argument("--force-stall-ms", type=float, default=0,
                    help="lock records this long halfway through each round, to check a stall is named (a check, not a figure)")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    drain_timeout = args.drain_timeout if args.drain_timeout is not None else 10 * args.seconds
    with run_lock():
        env = preflight(need=("receiptdb_ee", "numpy"))
        from receiptdb_ee import audit_chain

        for schema in (OFF, ON):
            # Dropped whole, a fresh schema: a chain row left by a run that didn't finish would carry its head into this
            # one, and verification would rightly fail it (`init_schema(reset=True)` drops the Enterprise tables too
            # since M4-54; the whole schema also takes the chain's functions).
            led = Ledger.connect(schema=schema)
            led.conn.execute(f"DROP SCHEMA {schema} CASCADE")
            led.close()
            led = Ledger.connect(schema=schema)
            led.init_schema()
            bulk_load(led, Data("clustered", 384, np.random.default_rng(0)), args.preload)
            if schema == ON:
                audit_chain.install(led)
            led.conn.execute("ANALYZE")
            led.close()
        settings = Ledger.connect(schema=OFF)
        env["settings"] = settings.conn.execute(
            "SELECT string_agg(name || '=' || setting, ', ' ORDER BY name) AS s FROM pg_settings WHERE name IN "
            "('synchronous_commit', 'commit_delay', 'wal_sync_method', 'fsync', 'shared_buffers')").fetchone()["s"]
        settings.close()
        results: dict = {"target": f"chained >= {TARGET:.0%} of unchained at 16 writers",
                         "preloaded_chunks": args.preload, "seconds_per_measurement": args.seconds,
                         "rounds": args.rounds, "batch_chunks": BATCH, "chain_interval_s": args.chain_interval, "drain_timeout_s": drain_timeout,
                         "slow_write_ms": args.slow_ms, "watch_ms": args.watch_ms, "slow_kept_per_writer": dbwatch.KEEP,
                         **({"forced_stall_ms": args.force_stall_ms} if args.force_stall_ms else {}),
                         "chain_delay": f"from a sample: up to {SAMPLE_TAKE} new events a {TICK} s tick, at most {SAMPLE_CAP} "
                                        "followed at once (chain_delay_sampled per round)",
                         "environment": env, "shapes": {}}
        for shape in args.shapes:
            results["shapes"][shape] = rows = []
            for w in args.writers:
                pairs = []
                for r in range(args.rounds):
                    order = (OFF, ON) if r % 2 == 0 else (ON, OFF)
                    got = {s: measure(s, shape, w, args.seconds, args.chain_interval, drain_timeout, args.slow_ms,
                                      args.watch_ms / 1000, args.force_stall_ms) for s in order}
                    pairs.append({"off": got[OFF], "on": got[ON],
                                  "ratio": round(got[ON]["chunks_per_s"] / got[OFF]["chunks_per_s"], 3)})
                off = statistics.median(p["off"]["chunks_per_s"] for p in pairs)
                on = statistics.median(p["on"]["chunks_per_s"] for p in pairs)
                # Each round compares the two schemas under the same conditions: the median of its ratios, not the ratio
                # of medians, which can pair one round's off with another's on.
                row = {"writers": w, "off_chunks_per_s": off, "on_chunks_per_s": on,
                       "ratio": round(statistics.median(p["ratio"] for p in pairs), 3),
                       "off_p99_ms": round(statistics.median(p["off"]["write_p99_ms"] for p in pairs), 2),
                       "on_p99_ms": round(statistics.median(p["on"]["write_p99_ms"] for p in pairs), 2),
                       "chain_lag_max_s": max(p["on"]["chain_lag_max_s"] or 0 for p in pairs),
                       "chain_delay_max_s": max(p["on"]["chain_delay_max_s"] or 0 for p in pairs),
                       "on_write_max_ms": max(p["on"]["write_max_ms"] for p in pairs),
                       "chain_drain_max_s": max(p["on"]["chain_drain_s"] for p in pairs),
                       "chain_drain_timeouts": sum(p["on"]["chain_drain_timeout"] for p in pairs),
                       "off_slow_writes": sum(p["off"]["slow_writes"] for p in pairs),
                       "on_slow_writes": sum(p["on"]["slow_writes"] for p in pairs), "rounds": pairs}
                rows.append(row)
                print(f"{shape:>5} {w:>3} writers: off {off:>8.1f}/s  on {on:>8.1f}/s  ratio {row['ratio']:.3f}  "
                      f"(p99 {row['off_p99_ms']} / {row['on_p99_ms']} ms, slowest {row['on_write_max_ms']} ms; chain lag max "
                      f"{row['chain_lag_max_s']} s, delay max {row['chain_delay_max_s']} s, "
                      f"drain {row['chain_drain_max_s']} s, {row['chain_drain_timeouts']} past the deadline; writes over {args.slow_ms:g} ms "
                      f"{row['off_slow_writes']} / {row['on_slow_writes']}; rounds {[p['ratio'] for p in pairs]})", flush=True)
        led = Ledger.connect(schema=ON)
        results["chainer"] = chainer_capacity(led)
        print(f"chainer alone: {results['chainer']['events_per_s']} events/s", flush=True)
        results["chain"] = chain_state(led)
        at16 = [r["ratio"] for rows in results["shapes"].values() for r in rows if r["writers"] == 16]
        results["meets_target_at_16"] = min(at16) >= TARGET if at16 else None  # None: 16 writers not measured
        for schema in (OFF, ON):
            led.conn.execute(f"DROP SCHEMA {schema} CASCADE")
        led.close()
        print(f"chain verified: {results['chain']}; target met at 16 writers: {results['meets_target_at_16']}")
        Path(args.out).write_text(json.dumps(results, indent=2, default=str))


if __name__ == "__main__":
    main()
