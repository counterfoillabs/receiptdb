"""What the benchmark records about the database while it measures (roadmap M4-61, `10-performance.md` P31 and P32):
`bench.chain` names a write over 100 ms (the statement that took it, the time outside the statements, what its
backend waited on) with the checkpoint counts around a round; `bench.api_load` samples the database machine's CPU
and the backends' wait events each second, and counts the concurrency gate's waits (`bench.api_gate`)."""

import asyncio
import contextlib
import json
import os
import threading
import time
import uuid

import psycopg
import pytest

from bench import api_gate, dbwatch
from receiptdb import Ledger, record_id, server
from tests.helpers import wait_for

SCHEMA = "receipt_test_dbwatch"


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


@pytest.fixture
def app_name(led):
    """A name of this test's own, as the chain's writers carry `bench.chain.APP`, so the watcher follows them alone."""
    name = f"receipt-test-dbwatch-{uuid.uuid4().hex[:8]}"
    led.conn.execute(f"SET application_name = '{name}'")
    return name


@pytest.fixture
def watcher(app_name):
    conn = Ledger.connect(schema=SCHEMA).conn
    w = dbwatch.StallWatch(conn, app_name, interval=0.01, held_ms=50)
    yield w
    if w._thread.is_alive():
        w.stop()
    conn.close()


@pytest.fixture
def plain_role(led):
    """A role that isn't a superuser, for the refusals: SET ROLE to it on the connection under test."""
    role = f"receipt_test_plain_{uuid.uuid4().hex[:8]}"
    led.conn.execute(f"CREATE ROLE {role} NOSUPERUSER NOLOGIN")
    yield role
    led.conn.execute(f"DROP ROLE {role}")


HOLD_MS = 300  # how long `records_locked` holds the lock once a write waits on it


@contextlib.contextmanager
def records_locked(watcher, ms: float = HOLD_MS):
    """`records` held in SHARE mode by another connection; yields its PID. Released once a backend has waited on it
    for `ms` and `watcher` has a sample of that wait naming the holder: the barrier is the wait itself, not a clock
    started at the lock. A release `ms` after the lock was taken left the write's INSERT whatever the client hadn't
    spent getting there: on a busy runner the batch reached its pipeline 25 to 150 ms late here, past 300 ms on CI,
    and the record named the pipeline at 230 ms, or at 3.78 ms with the lock gone, or a COPY (the flake on #197 and
    #207; findings, section EE)."""
    other, observer = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    locked, release, done = threading.Event(), threading.Event(), threading.Event()
    failed: list[str] = []

    def hold():
        with other.conn.transaction():
            other.conn.execute("LOCK TABLE records IN SHARE MODE")
            locked.set()
            release.wait(30)

    def until(check, what: str, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while not done.is_set():
            if check():
                return True
            if time.monotonic() > deadline:
                failed.append(f"timed out after {timeout} s waiting for {what}")
                return False
            time.sleep(0.005)
        return False

    def release_when_seen(pid: int):
        try:
            waiting = lambda: observer.conn.execute(  # noqa: E731
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = %s "
                "AND %s = ANY(pg_blocking_pids(pid))) AS w",  # the writer: an autovacuum's wait isn't the clock's start
                (watcher.app, pid)).fetchone()["w"]
            if until(waiting, "a write waiting on the lock"):
                since = time.monotonic()
                until(lambda: time.monotonic() - since >= ms / 1000, f"{ms} ms of the wait")
                until(lambda: any(s["wait"] == "Lock:relation" and pid in [b["pid"] for b in s.get("blocked_by", [])]
                                  for s in list(watcher.samples)), "the watcher's sample of the wait")
        finally:
            release.set()

    holder = threading.Thread(target=hold)
    holder.start()
    releaser = None
    try:
        assert locked.wait(10), "the holder never took the lock"
        pid = other.conn.info.backend_pid
        releaser = threading.Thread(target=release_when_seen, args=(pid,))
        releaser.start()
        yield pid
    finally:
        done.set()
        release.set()
        holder.join()
        if releaser is not None:
            releaser.join()
        other.close()
        observer.close()
    assert not failed, failed


@pytest.mark.timing
def test_a_write_held_by_a_lock_is_named_with_its_statement_and_wait_event(led, watcher):
    src = led.put_source("dbwatch", "doc://dbwatch", {"trust": "verified", "license": "internal"})
    timer = dbwatch.WriteTimer(led.conn, slow_ms=100)
    timer.start()
    led.derive("chunk", "a quick one", [src], "split@1")
    timer.stop()
    assert timer.report()["slow_n"] == 0 and timer.report()["writes"] == 1  # under the bound: counted, not recorded

    watcher.start()
    with records_locked(watcher) as holder_pid:
        timer.start()
        led.derive("chunk", "held by the lock", [src], "split@1")
        took = timer.stop()
    watcher.stop()
    report = timer.report()
    assert report["slow_n"] == 1 and report["writes"] == 2
    [w] = report["slow"]
    assert w["pid"] == led.conn.info.backend_pid and w["ms"] == pytest.approx(took * 1000, abs=0.01) and w["ms"] >= HOLD_MS
    assert "INSERT INTO records" in w["statement"], w
    # the lock is the statement's: all of the hold, and the client's own time a fraction of it (booked outside, the
    # hold would be there in full)
    assert w["statement_ms"] >= HOLD_MS and w["statements_ms"] <= w["ms"] and w["outside_ms"] < HOLD_MS / 2, w
    assert w["at"] <= time.time() and w["statements"] >= 3  # BEGIN, the statements, COMMIT
    [named] = dbwatch.attribute(report["slow"], watcher.samples)
    waits = {(x["state"], x["wait"]) for x in named["watched"]}
    assert ("active", "Lock:relation") in waits, named["watched"]
    seen = next(x for x in named["watched"] if x["wait"] == "Lock:relation")
    assert seen["reads"] >= 1 and seen["held_ms_max"] >= 50 and "records" in seen["query"]
    # the holder named in the result, with what it ran (EE-2)
    [holder] = seen["blocked_by"]
    assert holder["pid"] == holder_pid and holder["query"] == "LOCK TABLE records IN SHARE MODE", holder
    assert holder["state"] == "idle in transaction" and holder["backend_type"] == "client backend"
    assert all("blocked_by" not in x for x in named["watched"] if x["wait"] != "Lock:relation")


@pytest.mark.timing
def test_a_batch_write_held_by_a_lock_names_the_pipelines_insert(led, watcher):
    # derive_many's INSERTs run in a pipeline: their answers arrive at the block's end, which is timed as one
    # statement named with them, so the lock is the pipeline's time, not the client's (EE-1).
    src = led.put_source("dbwatch", "doc://dbwatch", {"trust": "verified", "license": "internal"})
    timer = dbwatch.WriteTimer(led.conn, slow_ms=100)

    def batch(tag):  # as bench.chain's batch shape builds it: 50 chunks and their embeddings
        items = []
        for j in range(50):
            text = f"{tag} {j}"
            items.append({"kind": "chunk", "payload": text, "inputs": [src], "transform": "split@1"})
            items.append({"kind": "embedding", "payload": "", "inputs": [record_id("chunk", text, [src], "split@1", None)],
                          "transform": "embed:m", "embedding": [float(j + 1), 1.0, 0.0], "embedding_model": "m"})
        led.derive_many(items)

    watcher.start()
    with records_locked(watcher) as holder_pid:
        timer.start()
        batch("held")
        timer.stop()
    watcher.stop()
    [w] = timer.report()["slow"]
    assert w["statement"].startswith("PIPELINE: INSERT INTO records"), w
    assert len(w["statement"]) == 120  # the first 120 characters: the records INSERT fills them
    assert w["statement_ms"] >= HOLD_MS and w["outside_ms"] < HOLD_MS / 2, w  # EE-1's build booked the hold outside
    [named] = dbwatch.attribute([w], watcher.samples)
    seen = next(x for x in named["watched"] if x["wait"] == "Lock:relation")
    assert "INSERT INTO records" in seen["query"] and [h["pid"] for h in seen["blocked_by"]] == [holder_pid], seen

    timer = dbwatch.WriteTimer(led.conn, slow_ms=0)  # unlocked: each COPY says it includes the client's rows
    timer.start()
    batch("free")
    timer.stop()
    labels = [dbwatch._label(led.conn, q) for q, _ in timer.statements]
    assert sum(x.startswith("COPY, with the client's rows: COPY ") for x in labels) == 3, labels
    assert sum(x.startswith("PIPELINE: ") for x in labels) == 1, labels


@pytest.mark.timing
def test_a_pause_outside_the_statements_is_named_as_the_client(led, watcher):
    timer = dbwatch.WriteTimer(led.conn, slow_ms=100)
    watcher.start()
    timer.start()
    with led.conn.transaction():
        led.conn.execute("SELECT 1")
        time.sleep(0.25)  # the client, between two statements of one transaction
        led.conn.execute("SELECT 2")
    timer.stop()
    watcher.stop()
    [w] = timer.report()["slow"]
    assert w["outside_ms"] >= 200 and w["statement_ms"] < 50, w
    [named] = dbwatch.attribute([w], watcher.samples)
    assert ("idle in transaction", "Client:ClientRead") in {(x["state"], x["wait"]) for x in named["watched"]}, named


@pytest.mark.timing
def test_a_slow_commit_is_named_commit(led):
    # A deferred constraint trigger runs at COMMIT, which psycopg sends without a cursor: the block's end is timed too.
    led.conn.execute("CREATE TABLE slow_commit (n int)")
    led.conn.execute("""CREATE FUNCTION slow_commit_sleep() RETURNS trigger LANGUAGE plpgsql
                        AS $$ BEGIN PERFORM pg_sleep(0.2); RETURN NULL; END $$""")
    led.conn.execute("""CREATE CONSTRAINT TRIGGER slow_commit_at_commit AFTER INSERT ON slow_commit
                        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow_commit_sleep()""")
    timer = dbwatch.WriteTimer(led.conn, slow_ms=100)
    timer.start()
    with led.conn.transaction():
        led.conn.execute("INSERT INTO slow_commit VALUES (1)")
    timer.stop()
    [w] = timer.report()["slow"]
    assert w["statement"] == "COMMIT" and w["statement_ms"] >= 200, w


def test_a_write_that_fails_names_its_rollback_and_raises(led):
    timer = dbwatch.WriteTimer(led.conn, slow_ms=0)
    timer.start()
    with pytest.raises(psycopg.errors.UndefinedTable), led.conn.transaction():
        led.conn.execute("SELECT * FROM no_such_table")
    timer.stop()
    assert [q for q, _ in timer.statements] == ["BEGIN", "SELECT * FROM no_such_table", "ROLLBACK"]
    [w] = timer.report()["slow"]
    assert w["statements"] == 3
    assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_executemany_is_one_statement_and_the_slowest_writes_are_kept(led):
    # psycopg's executemany opens a pipeline of its own: timed once, as the executemany
    led.conn.execute("CREATE TABLE many (n int)")
    timer = dbwatch.WriteTimer(led.conn, slow_ms=0, keep=2)
    timer.start()
    with led.conn.transaction(), led.conn.cursor() as cur:
        cur.executemany("INSERT INTO many VALUES (%s)", [(1,), (2,), (3,)])
    timer.stop()
    assert [q for q, _ in timer.statements] == ["BEGIN", "INSERT INTO many VALUES (%s)", "COMMIT"]
    # KEEP's heap keeps the slowest: three more writes of 0.3, 0.1 and 0.2 s keep 0.3 and 0.2
    for seconds in (0.3, 0.1, 0.2):
        timer.start()
        timer._t0 -= seconds
        timer.stop()
    report = timer.report()
    assert report["writes"] == 4 and report["slow_n"] == 4
    assert sorted(round(r["ms"] / 100) for r in report["slow"]) == [2, 3]


def test_the_checkpoint_counts_around_a_round_name_a_checkpoint(led):
    before = dbwatch.checkpoint_counts(led.conn)
    led.conn.execute("CHECKPOINT")
    delta = dbwatch.counts_delta(before, dbwatch.checkpoint_counts(led.conn))
    if led.conn.info.server_version >= 170000:  # PostgreSQL 17 moved the checkpoint counts to pg_stat_checkpointer
        assert delta["checkpointer.num_requested"] >= 1, delta
        assert "bgwriter.buffers_clean" in delta and "bgwriter.checkpoints_req" not in delta
    else:
        assert delta["bgwriter.checkpoints_req"] >= 1, delta
    assert all(isinstance(v, (int, float)) for v in delta.values())


def test_the_writers_sessions_log_slow_statements_or_say_why_not(led, plain_role):
    assert dbwatch.log_slow_statements(led.conn) is None
    shown = {name: led.conn.execute(f"SHOW {name}").fetchone()[name] for name, _ in dbwatch.SLOW_LOG}
    assert shown == {"log_min_duration_statement": "100ms", "log_lock_waits": "on", "deadlock_timeout": "100ms"}
    led.conn.execute("RESET ALL")
    led.conn.execute(f"SET ROLE {plain_role}")
    try:
        why = dbwatch.log_slow_statements(led.conn)
        assert why.startswith("InsufficientPrivilege: permission denied to set parameter"), why
        # nothing set: one transaction for the three
        assert led.conn.execute("SHOW log_min_duration_statement").fetchone()["log_min_duration_statement"] == "-1"
    finally:
        led.conn.execute("RESET ROLE")


def test_the_watchers_need_an_autocommit_connection(led):
    # Inside a transaction, pg_stat_activity is one snapshot: every read would see the first one's backends.
    other = Ledger.connect(schema=SCHEMA)
    try:
        other.conn.autocommit = False
        with pytest.raises(ValueError, match="autocommit"):
            dbwatch.StallWatch(other.conn, "x")
        with pytest.raises(ValueError, match="autocommit"):
            dbwatch.DatabaseSampler(other.conn)
    finally:
        other.close()


@pytest.mark.timing
def test_the_database_sampler_reads_cpu_and_wait_events(led):
    conn = Ledger.connect(schema=SCHEMA).conn
    sleeper = Ledger.connect(schema=SCHEMA)
    t = threading.Thread(target=lambda: sleeper.conn.execute("SELECT pg_sleep(1.5)"))
    t.start()
    sampler = dbwatch.DatabaseSampler(conn, interval=0.25).start()
    try:
        wait_for(lambda: any("active Timeout:PgSleep" in s["waits"] for s in sampler.seconds), "a sample of the pg_sleep")
    finally:
        got = sampler.stop()
        t.join()
        sleeper.close()
        conn.close()
    assert got["samples"] >= 1 and got["interval_s"] == 0.25 and "error" not in got
    assert got["cpus"] >= 1 and got["cpu_busy_cores_mean"] is not None and 0 <= got["cpu_busy_cores_mean"] <= got["cpus"]
    assert "cpu_unavailable" not in got
    assert got["backends_mean"]["active Timeout:PgSleep"] > 0
    second = got["seconds"][0]
    assert set(second["cpu"]) == {"busy", "iowait", "steal", "cpus"} and second["t"] > 0


@pytest.mark.timing
def test_a_database_sampler_without_proc_stat_says_why(led, plain_role):
    conn = Ledger.connect(schema=SCHEMA).conn
    conn.execute(f"SET ROLE {plain_role}")
    sampler = dbwatch.DatabaseSampler(conn, interval=0.1).start()
    try:
        wait_for(lambda: len(sampler.seconds) >= 2, "two samples")
    finally:
        got = sampler.stop()
        conn.execute("RESET ROLE")
        conn.close()
    assert got["cpu_busy_cores_mean"] is None and got["cpus"] is None
    assert got["cpu_unavailable"].startswith("InsufficientPrivilege: permission denied"), got["cpu_unavailable"]
    assert all(s["cpu"] is None for s in got["seconds"]) and "error" not in got  # the wait events still sampled


def test_cpu_cores_from_two_reads_of_proc_stat():
    a = dbwatch._cpu_line("cpu  100 0 100 700 50 0 0 50 0 0\ncpu0 1 1 1 1\ncpu1 1 1 1 1\nintr 5\n")
    b = dbwatch._cpu_line("cpu  200 0 200 1300 150 0 0 150 0 0\ncpu0 1 1 1 1\ncpu1 1 1 1 1\nintr 5\n")
    # 1,000 jiffies elapsed: 200 busy, 600 idle, 100 iowait, 100 stolen, over 2 CPUs
    assert dbwatch.cpu_cores(a, b) == {"busy": 0.4, "iowait": 0.2, "steal": 0.2, "cpus": 2}
    assert dbwatch.cpu_cores(b, b)["busy"] == 0.0


@pytest.fixture
def timed_gate():
    """bench.api_gate's timing installed on ConcurrencyGate for the test only, its counts fresh."""
    gate = server.ConcurrencyGate
    with pytest.MonkeyPatch.context() as m:
        m.setattr(gate, "__call__", gate.__call__)
        m.setattr(gate, "_wait", gate._wait)
        m.setattr(gate, "_bench_timed", False, raising=False)
        m.setattr(api_gate, "COUNTS", api_gate._Counts())
        api_gate._install()
        yield m


@pytest.mark.timing
def test_the_gate_counts_and_times_a_queued_request(timed_gate, tmp_path):
    async def app(scope, receive, send):
        await asyncio.sleep(0.2)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    async def requests():
        gate = server.ConcurrencyGate(app, limit=1, timeout=5)
        sent = []

        async def one(path):
            async def receive():
                await asyncio.sleep(10)  # no body: the gate's watch for a disconnect waits
                return {"type": "http.disconnect"}

            async def send(message):
                sent.append(message)
            await gate({"type": "http", "path": path}, receive, send)
        await asyncio.gather(one("/v1/search"), one("/v1/search"), one("/health"))
        return sent
    sent = asyncio.run(requests())
    assert sum(m["type"] == "http.response.start" for m in sent) == 3
    counts = api_gate.COUNTS
    assert counts.requests == 2 and counts.unserved == 0  # /health bypasses the gate and isn't counted
    [waited] = counts.waits
    assert waited >= 150

    timed_gate.setenv(api_gate.DIR, str(tmp_path))
    api_gate.write()
    api_gate.write()  # once a process
    [f] = tmp_path.glob("gate-*.json")
    assert json.loads(f.read_text())["pid"] == os.getpid()
    got = api_gate.summarise(tmp_path, processes=2)
    assert got["requests"] == 2 and got["queued"] == 1 and got["queued_share"] == 0.5 and got["unserved"] == 0
    assert got["wait_max_ms"] >= 150 and got["wait_p50_ms"] == got["wait_max_ms"]
    assert got["wait_p95_ms_all"] == got["wait_max_ms"]  # the 95th of [0, wait] is the wait
    assert got["processes"] == 1 and got["processes_missing"] == 1


def test_a_server_process_writes_its_gate_counts_at_its_lifespans_end(timed_gate, tmp_path):
    async def fake(scope, receive, send):  # the product's app, answering the lifespan
        assert scope["type"] == "lifespan"
        while (await receive())["type"] != "lifespan.shutdown":
            await send({"type": "lifespan.startup.complete"})
        await send({"type": "lifespan.shutdown.complete"})
    timed_gate.setattr(server, "create_app", lambda: fake)
    timed_gate.setattr(api_gate.atexit, "register", lambda f: None)  # not this test process's exit
    timed_gate.setenv(api_gate.DIR, str(tmp_path))
    app = api_gate.create_app()
    messages = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])

    async def receive():
        return next(messages)

    async def send(message):
        pass
    assert not list(tmp_path.glob("gate-*.json"))
    asyncio.run(app({"type": "lifespan"}, receive, send))
    [f] = tmp_path.glob("gate-*.json")
    assert json.loads(f.read_text()) == {"pid": os.getpid(), "requests": 0, "queued": 0, "unserved": 0, "waits_ms": []}
