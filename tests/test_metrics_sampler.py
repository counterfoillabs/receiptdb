"""GH-4 4a: `/metrics` serves the last operational sample, taken on a thread of its own every 10 s while the process
is scraped (receiptdb/metrics_sampler.py). A scrape runs no statement; unscraped, the thread runs none either."""

import os
import threading
import time

import pytest

pytest.importorskip("prometheus_client")

from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import Ledger  # noqa: E402
from receiptdb.metrics_sampler import MetricsSampler  # noqa: E402
from tests.helpers import DIRECT_DSN, RoundTrips  # noqa: E402

ROOT = __import__("pathlib").Path(__file__).resolve().parents[1]

SCHEMA = "receipt_test_metrics_sampler"


class FakeConn:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def sampler(take=None, **kw) -> tuple[MetricsSampler, list]:
    taken, conns = [], []

    def connect():
        conns.append(FakeConn())
        return conns[-1]

    def default_take(conn):
        taken.append(time.monotonic())
        return {"n": len(taken)}
    s = MetricsSampler(take or default_take, connect, **kw)
    return s, conns


def wait_for(cond, timeout: float = 5.0) -> None:
    end = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.005)


def test_a_scrape_reads_the_last_sample_and_its_age_and_none_before_the_first():
    s, conns = sampler(interval=60)
    assert s.latest() == (None, None)  # before the start's sample: the age gauge says -1
    assert s.refresh() and s.latest()[0] == {"n": 1} and 0 <= s.latest()[1] < 1
    assert len(conns) == 1


def test_while_scraped_the_sample_is_never_older_than_the_interval_plus_a_refresh():
    def slow(conn):
        time.sleep(0.01)
        return {}
    s, _ = sampler(take=slow, interval=0.05, active=10)
    s.start()
    try:
        wait_for(lambda: s.latest()[0] is not None)
        ages = []
        for _ in range(100):
            ages.append(s.latest()[1])
            time.sleep(0.005)
        assert max(ages) <= 0.05 + 0.01 + 0.05  # the interval, one refresh, and the scheduler's slack
    finally:
        s.stop()


def test_unscraped_it_closes_its_connection_and_samples_nothing_until_a_scrape_wakes_it():
    s, conns = sampler(interval=0.02, active=0.1, cap=0.1)
    s.start()
    try:
        wait_for(lambda: s.refreshes >= 3)  # a start counts as a scrape: on the timer from the start
        wait_for(lambda: conns[-1].closed)  # unscraped past its window: idle, its connection closed
        s.latest()
        wait_for(lambda: len(conns) == 2 and s.refreshes >= 6)  # scraped: woken, on the timer again
        wait_for(lambda: conns[-1].closed)  # and idle again
        idle_at = s.refreshes
        time.sleep(0.3)
        assert s.refreshes == idle_at  # nothing while idle
        value, age = s.latest()  # the first scrape after idle: the old sample, its age saying so, served at once
        assert value is not None and age >= 0.3
        wait_for(lambda: s.refreshes > idle_at)  # and the thread wakes and refreshes at once
        wait_for(lambda: s.latest()[1] < 0.1)
        # One connection at a time, closed at each idle spell (after the start's window, unscraped, and after the
        # scraped spell): a new one for each
        assert len(conns) == 3 and all(c.closed for c in conns[:-1])
    finally:
        s.stop()
    assert conns[-1].closed and not s._thread.is_alive()


def test_a_failed_refresh_keeps_the_last_sample_counts_it_and_ages():
    calls, failed = [], []

    def take(conn):
        calls.append(1)
        if len(calls) > 1:
            raise RuntimeError("boom")
        return {"ok": True}
    s, conns = sampler(take=take, failed=lambda: failed.append(1))
    assert s.refresh() and not s.refresh()
    assert s.latest()[0] == {"ok": True} and failed == [1]
    assert not conns[0].closed  # a statement's error: the connection is kept; a lost one is reopened


def test_shutdown_is_clean_while_idle_and_while_sampling():
    s, conns = sampler(interval=60, active=0, cap=0)
    s.start()
    wait_for(lambda: s.refreshes == 1)
    s.stop()
    assert not s._thread.is_alive() and conns[0].closed
    go = threading.Event()

    def blocked(conn):
        go.wait(1)
        return {}
    s, conns = sampler(take=blocked)
    s.start()
    wait_for(lambda: s.refreshes == 1)
    go.set()
    s.stop()  # the sample under way finishes first
    assert not s._thread.is_alive() and conns[0].closed


@pytest.fixture(params=["session", "transaction"])
def app(request, monkeypatch):
    """The server in both pooling modes: session on RECEIPTDB_DSN, transaction through a real PgBouncer when the
    suite names one, the sampler on the direct DSN either way."""
    import psycopg

    from receiptdb.server import create_app
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    dsn = None
    if request.param == "transaction":
        dsn = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
        if not dsn:
            pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
        monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOLER", request.param)
    monkeypatch.delenv("RECEIPTDB_METRICS_TOKEN", raising=False)
    monkeypatch.setenv("RECEIPTDB_INCARNATION_CHECK_SECONDS", "3600")  # the watch's pooled read, not the scrapes'
    with TestClient(create_app(dsn=dsn, schema=SCHEMA, api_key="k") if dsn else
                    create_app(schema=SCHEMA, api_key="k")) as c:
        yield c
        sampler = c.app.state.metrics_sampler
    # The lifespan's end stops the thread and closes its connection (every test here checks it)
    assert not sampler._thread.is_alive() and sampler._conn is None


def test_a_burst_of_scrapes_runs_no_statement_and_one_sample_at_most(app, monkeypatch):
    sampler = app.app.state.metrics_sampler
    wait_for(lambda: sampler.at is not None)  # the start's sample, on the sampler's thread
    pooled = []
    real = app.app.state.pool.connection

    def counted(*a, **k):  # the server's own background readers (the incarnation watch's check) aren't a scrape's
        if threading.current_thread().name not in RoundTrips.IGNORED_THREADS:
            pooled.append(threading.current_thread().name)
        return real(*a, **k)
    monkeypatch.setattr(app.app.state.pool, "connection", counted)
    before = sampler.refreshes
    for _ in range(20):
        r = app.get("/metrics")
        assert r.status_code == 200 and "receiptdb_metrics_sample_age_seconds " in r.text
    assert pooled == []  # no pooled connection, so no statement, inside a scrape
    assert sampler.refreshes - before <= 1  # the burst within one interval: one refresh at most, on the thread
    age = float(next(line.split()[1] for line in r.text.splitlines()
                     if line.startswith("receiptdb_metrics_sample_age_seconds ")))
    assert 0 <= age <= 10 + 5


def test_the_served_series_match_a_sample_taken_by_hand(app):
    led = Ledger.connect(schema=SCHEMA)
    try:
        by_hand = led.operational_stats()
    finally:
        led.close()
    sampler = app.app.state.metrics_sampler
    assert sampler.refresh()
    served = sampler.latest()[0]["queues"]["default"]
    for key in ("rederive_pending", "webhook_pending", "chain_pending", "vectors_unopened"):
        assert served.get(key) == by_hand.get(key), key
    body = app.get("/metrics").text
    assert f'receiptdb_rederive_queue_pending{{tenant="default"}} {float(by_hand["rederive_pending"])}' in body
    assert "receiptdb-metrics-sampler" in {r[0] for r in psycopg_application_names()}


def psycopg_application_names() -> list[tuple]:
    import psycopg
    with psycopg.connect(DIRECT_DSN, autocommit=True) as conn:
        return conn.execute("SELECT application_name FROM pg_stat_activity WHERE datname = current_database()"
                            ).fetchall()


def simulate(workers: int, hours: float, *, warm: float = 4.0, every: float = 15.0, seed: int = 1, **kw):
    """`workers` processes behind one port, started together, a scrape every `every` s going to one at random (the
    kernel's accept spread), on a simulated clock: (the share of the scrapes after `warm` hours that found their process
    idle, the share served a sample over a minute old). An idle process's sample is as old as the gap since its last
    scrape (or its start); an active one's at most the interval."""
    import random
    now = [0.0]
    procs = [MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], **kw) for _ in range(workers)]
    last = [0.0] * workers  # the start, which counts as a scrape
    pick = random.Random(seed)
    counted = idle = stale = 0
    while now[0] < (warm + hours) * 3600:
        now[0] += every
        w = pick.randrange(workers)
        before = procs[w].idle_scrapes
        procs[w].latest()
        if now[0] > warm * 3600:
            counted += 1
            if procs[w].idle_scrapes > before:
                idle += 1
                stale += now[0] - last[w] > 60
        last[w] = now[0]
    return idle / counted, stale / counted


@pytest.mark.parametrize("workers", [8, 32])
def test_with_workers_behind_one_port_no_scrape_lands_on_an_idle_process(workers):
    """Fable on #327: each of P workers is scraped about every P × 15 s, at random. With a fixed two-minute window a
    third of the scrapes at 8 workers (more than three quarters at 32) found their process idle and were served a sample
    as old as the gap; the learned window (4 × the longest recent gap, 2 min to 2 h) leaves none in steady state."""
    fixed_idle, fixed_stale = simulate(workers, 24, cap=120)  # the window held at its two-minute floor: before the fix
    for seed in (1, 2, 3):
        idle, stale = simulate(workers, 24, seed=seed)
        assert (idle, stale) == (0.0, 0.0), (workers, seed, idle, stale)
    assert fixed_idle > {8: 0.3, 32: 0.7}[workers] and fixed_stale > {8: 0.15, 32: 0.6}[workers]


@pytest.mark.parametrize("every", [15.0, 30.0])
@pytest.mark.parametrize("workers", [8, 32])
def test_the_first_hour_after_a_start_lands_on_no_idle_process(workers, every):
    """Fable on #328: before the window has learned, a two-minute window left 5% of the first hour's scrapes idle at 8
    workers and 28% at 32 (53% at a 30 s scrape interval). A process starts at the cap and shrinks to the learned window
    after LEARNED_AFTER gaps; a start counts as a scrape, so it samples on its timer from the start."""
    for seed in range(1, 11):
        idle, stale = simulate(workers, 1, warm=0, every=every, seed=seed)
        assert (idle, stale) == (0.0, 0.0), (workers, every, seed, idle, stale)


def test_one_worker_still_goes_idle_two_minutes_after_its_scraper_stops():
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0])
    assert s._window == 7200 and s._active()  # from its start, at the cap, until it has learned
    for _ in range(100):
        now[0] += 15
        s.latest()
    assert s._window == 120 and s._active()
    now[0] += 121
    assert not s._active()
    now[0] += 3 * 3600  # an idle spell isn't learned as cadence: the window stays at its floor
    s.latest()
    assert s._window == 120


def test_overdue_is_zero_for_an_idle_process_and_grows_for_a_stuck_one():
    """The stale-sample alert reads `receiptdb_metrics_sample_overdue_seconds`, not the age: the first scrape after an
    idle spell is served an old sample (its age large) but the sampler isn't behind; a sampler whose refreshes fail or
    hang is, and by more at each scrape."""
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], active=120, cap=120)
    assert s.refresh() and s.overdue() == 0
    s.latest()
    now[0] += 3600  # an idle hour (the thread would have stopped), then a scrape: old sample, nothing overdue
    assert s.latest()[1] == 3600 and s.overdue() == 0
    now[0] += 5
    assert s.refresh() and s.overdue() == 0
    s.take = lambda conn: 1 / 0  # now every refresh fails, while scraped
    for _ in range(20):
        now[0] += 15
        s.latest()
        s.refresh()
    assert s.overdue() == 20 * 15 - 10


def alert_run(workers: int, every: float, seed: int, peers, stall: float = 1800.0, hours: float = 1.25):
    """One pod: `workers` real samplers sharing a peers' directory, on one simulated clock, each refreshing on its
    timer while active (the thread's rule) except worker 0, whose sampler stalls at `stall`; a scrape every `every` s
    answered by a worker at random. The chart's rule (`max(...) > 240` for 1m) evaluated every 30 s on the scraped
    series, the latest value within Prometheus's 5-minute lookback: (when it first fired, whether it dropped while
    firing, whether it fired before the stall)."""
    import random
    now = [0.0]
    procs = [MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=peers, ident=f"w{i}")
             for i in range(workers)]
    for p in procs:
        p._publish(0.0)
    pick, series = random.Random(seed), []
    pending = fired = None
    dropped = early = False
    next_scrape, next_eval = every, 30.0
    while now[0] < hours * 3600:
        now[0] += 5.0
        for i, p in enumerate(procs):  # the threads: a refresh when due, while active
            if p._active() and not (i == 0 and now[0] > stall) and (p.at is None or now[0] - p.at >= p.interval):
                p.refresh()
        if now[0] >= next_scrape:
            next_scrape += every
            p = procs[pick.randrange(workers)]
            p.latest()
            series.append((now[0], p.overdue()))
        if now[0] >= next_eval:
            next_eval += 30.0
            recent = [v for at, v in series if now[0] - 300 < at <= now[0]]
            true = bool(recent) and recent[-1] > 240
            pending = (pending if pending is not None else now[0]) if true else None
            firing = pending is not None and now[0] - pending >= 60
            if firing and fired is None:
                fired = now[0]
                early = now[0] <= stall
            dropped |= fired is not None and not firing
    return fired, dropped, early


@pytest.mark.parametrize("every", [15.0, 30.0])
@pytest.mark.parametrize("workers", [8, 32, 64])
def test_the_stale_sample_alert_fires_for_one_stuck_worker_of_several_and_holds(workers, every, tmp_path):
    """Fable on #328: with P workers behind one port 1 scrape in P comes from the stuck one, so no rule on a worker's
    own value fires reliably (at 64 workers and a 30 s scrape, not within 30 minutes over any range). The workers
    share their samplers' state, and each scrape reports the worst: the chart's rule fires within 30 minutes of the
    stall (about 5), never before it, and doesn't drop while it lasts. 40 seeds were run for the PR; 1 here (each
    run writes and reads the peers' files, P a scrape)."""
    rule = (ROOT / "deploy/helm/receiptdb/templates/prometheusrule.yaml").read_text()
    assert "expr: max by (namespace) (receiptdb_metrics_sample_overdue_seconds) > 240\n          for: 1m" in rule
    for seed in (1,):
        peers = tmp_path / f"{seed}"
        peers.mkdir(mode=0o700)
        fired, dropped, early = alert_run(workers, every, seed, peers)
        assert fired is not None and fired - 1800 <= 30 * 60 and not dropped and not early, \
            (workers, every, seed, fired, dropped, early)


def test_a_dead_peers_state_goes_and_a_live_ones_lag_is_reported(tmp_path):
    now = [100.0]
    a = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="a")
    b = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="b")
    a.refresh()
    b.refresh()
    now[0] += 300  # b's sampler stuck; a keeps up
    a.refresh()
    assert a.overdue() == 300 - 10 and b.overdue() == 300 - 10  # a reports b's lag
    (tmp_path / "dead.json").write_text('{"pid": 99999999, "at": 0, "since": 0, "scraped": 0, "window": 7200, '
                                        '"interval": 10}')
    now[0] += 2
    assert a.overdue() == 302 - 10 and not (tmp_path / "dead.json").exists()
    b.stop()
    assert not (tmp_path / "b.json").exists()


def peer_state(**kw) -> str:
    import json
    import os
    return json.dumps({"pid": os.getpid(), "start": None, "at": 0.0, "since": 0.0, "scraped": 0.0, "window": 7200.0,
                       "interval": 10.0, **kw})


def test_an_unavailable_store_leaves_the_process_its_own_lag(tmp_path):
    (tmp_path / "file").write_text("")
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path / "file" / "d", ident="a")
    s.refresh()
    now[0] += 100
    s.latest()
    assert s.overdue() == 90


def test_a_corrupt_or_out_of_range_peer_never_fails_a_scrape(tmp_path):
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="a")
    s.refresh()
    (tmp_path / "junk.json").write_text("{not json")
    (tmp_path / "huge.json").write_text(peer_state(pid=10 ** 30))
    (tmp_path / "nan.json").write_text(peer_state(since=float("inf")).replace("Infinity", "1e999"))
    (tmp_path / "list.json").write_text("[1, 2]")
    now[0] += 5
    assert s.overdue() == 0.0


def test_a_torn_read_keeps_the_peers_last_good_state_for_a_grace(tmp_path):
    now = [100.0]
    a = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="a")
    b = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="b")
    a.refresh()
    b.refresh()
    now[0] += 300
    a.refresh()
    assert a.overdue() == 290  # b's lag
    (tmp_path / "b.json").write_text('{"pid": ')  # a torn file, as a racing writer used to leave
    now[0] += 2
    assert a.overdue() == 292  # b's last good state, not a dip to 0 that would reset the alert's `for`
    now[0] += 10  # past the grace: skipped (a's own lag left, 12 s since its sample)
    assert a.overdue() == 2


def test_concurrent_publishes_leave_no_torn_file(tmp_path):
    import json
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="a")
    s._publish(0.0)
    stop = threading.Event()

    def publish():
        while not stop.is_set():
            s._publish(0.0)
    threads = [threading.Thread(target=publish) for _ in range(4)]
    for t in threads:
        t.start()
    bad = reads = 0
    end = time.monotonic() + 1.5
    try:
        while time.monotonic() < end:
            reads += 1
            try:
                json.loads((tmp_path / "a.json").read_text())
            except ValueError:
                bad += 1
    finally:
        stop.set()
        for t in threads:
            t.join()
    assert reads > 100 and bad == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a.json"]  # no temporary file left


def test_a_directory_others_can_open_is_refused_once_with_a_warning(tmp_path, monkeypatch, caplog):
    import os

    from receiptdb import metrics_sampler
    monkeypatch.setenv("RECEIPTDB_PIN_PORT", "0.0.0.0:8080")
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    d = tmp_path / f"receiptdb-metrics-{os.getuid()}-0.0.0.0_8080"
    d.mkdir()
    d.chmod(0o777)
    with caplog.at_level("WARNING", logger="receiptdb.metrics"):
        assert metrics_sampler.peers_dir() is None and metrics_sampler.peers_dir() is None
    assert sum("is refused" in r.getMessage() for r in caplog.records) == 1
    d.chmod(0o700)
    assert metrics_sampler.peers_dir() == d


def test_a_removed_directory_is_made_again_at_the_next_publish(tmp_path):
    import shutil
    d = tmp_path / "peers"
    d.mkdir(mode=0o700)
    s = MetricsSampler(lambda conn: {}, FakeConn, peers=d, ident="a")
    s._publish(0.0)
    shutil.rmtree(d)  # a temporary-file cleaner
    s._publish(1.0)
    assert (d / "a.json").exists() and oct(d.stat().st_mode & 0o777) == "0o700"


def test_a_reused_pids_file_reads_as_dead(tmp_path, monkeypatch):
    from receiptdb import metrics_sampler
    monkeypatch.setattr(metrics_sampler, "_start_time", lambda pid: "200")  # the pid's process now: started later
    now = [400.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=tmp_path, ident="a")
    s.refresh()
    (tmp_path / "old.json").write_text(peer_state(start="100"))  # left by the pid's earlier process, far behind
    (tmp_path / "same.json").write_text(peer_state(start="200", since=300.0, scraped=390.0))
    assert s.overdue() == 400 - 300 - 10  # the live one counts
    assert not (tmp_path / "old.json").exists() and (tmp_path / "same.json").exists()


def test_a_directory_swapped_for_a_link_mid_run_is_refused(tmp_path, caplog):
    """Fable on #328: the directory is checked (lstat: not a link, ours, 0700) before every publish and every read,
    so a link swapped in after the start is never written through, nor read."""
    d, elsewhere = tmp_path / "peers", tmp_path / "elsewhere"
    d.mkdir(mode=0o700)
    elsewhere.mkdir(mode=0o700)
    now = [0.0]
    s = MetricsSampler(lambda conn: {}, FakeConn, clock=lambda: now[0], peers=d, ident="a")
    s.refresh()
    assert (d / "a.json").exists()
    (elsewhere / "b.json").write_text(peer_state(since=0.0, scraped=0.0))  # a stuck "peer" the link would show
    (d / "a.json").unlink()
    d.rmdir()
    d.symlink_to(elsewhere)  # swapped mid-run
    now[0] += 100
    with caplog.at_level("WARNING", logger="receiptdb.metrics"):
        s.refresh()
        s.latest()
        assert s.overdue() == 0.0  # its own lag only (fresh); the linked directory's "peer" isn't read
    assert sorted(p.name for p in elsewhere.iterdir()) == ["b.json"]  # nothing written through the link
    assert any("isn't a directory" in r.getMessage() for r in caplog.records)
