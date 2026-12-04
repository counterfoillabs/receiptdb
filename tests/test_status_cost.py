"""/v1/status and /ready cost the same at any size (GH-16): status counts exactly and inline while records and vectors
are small, and past `COUNT_EXACT_BYTES` serves the last exact counts a background refresh took (one per schema at a
time, only while status is polled), with the planner's estimates (`counts: pending`) until the first is in; the
index's "needed" count stops at the threshold; /ready counts nothing."""

import concurrent.futures
import contextlib
import threading
import time

import psycopg
import psycopg.sql
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

import receiptdb.ledger as ledger_mod  # noqa: E402
from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from receiptdb.status_counts import StatusCounts  # noqa: E402

EMB = HashEmbedder("hash-bow@v1", dim=16)
SCHEMA = "receipt_test_status_cost"
EXACT = {"active": {"source": 9, "chunk": 180, "embedding": 180},
         "retracted": {"source": 1, "chunk": 20, "embedding": 20}}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    for s in range(10):
        src = ledger.put_source(f"source {s}", f"doc://{s}", {"trust": "verified", "license": "internal"})
        for c in range(20):
            ledger.embed(ledger.derive("chunk", f"topic{s} item{c}", [src], "split@1"), EMB)
    ledger.retract("doc://9", "gone")  # a second status, cascading to its chunks and embeddings
    ledger.conn.execute("ANALYZE records; ANALYZE vectors")
    yield ledger
    ledger.close()


@pytest.fixture
def scans(monkeypatch):
    """The exact counts' scans, with the thread that ran each: the only statements that read all of records or
    vectors."""
    calls: list[tuple[str, str]] = []

    def counted(name, fn):
        def wrapper(self, *a, **k):
            calls.append((name, threading.current_thread().name))
            return fn(self, *a, **k)
        return wrapper
    monkeypatch.setattr(Ledger, "stats", counted("records", Ledger.stats))
    monkeypatch.setattr(Ledger, "index_counts", counted("vectors", Ledger.index_counts))
    return calls


@pytest.fixture
def api(led):
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as client:
        client.headers["Authorization"] = "Bearer k"
        yield client


def test_a_small_ledger_is_counted_exactly_by_the_call(led, api, scans):
    body = api.get("/v1/status").json()
    assert body["records"] == EXACT and body["counts"] == "exact" and body["counts_age_s"] == 0.0
    assert body["counted_at"] and body.get("records_estimate") is None
    ann = body["ann_index"]
    assert (ann["vectors"], ann["retired"], ann["to_retire"]) == (200, 0, 20) and "approximate" not in ann
    assert {"model", "state", "needed", "threshold", "leftover", "building", "dim"} <= set(ann)
    assert {name for name, _ in scans} == {"records", "vectors"}
    assert not api.app.state.status_counts.queued(led.schema())  # nothing in the background


def test_past_the_size_the_first_call_is_pending_then_the_counts_are_served(led, api, scans, monkeypatch):
    monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    counter = api.app.state.status_counts
    started = []
    monkeypatch.setattr(counter, "_start", started.append)
    body = api.get("/v1/status").json()
    assert scans == []  # no scan of records or vectors on the request
    assert body["counts"] == "pending" and body["records"] == {} and body["counted_at"] is None
    assert body["records_estimate"] == 410 and body["ann_index"]["approximate"] is True
    assert body["ann_index"]["vectors"] == 200  # the vectors table's estimate (every model's)
    assert not {"retired", "to_retire"} & set(body["ann_index"]) and "counts_error" not in body
    assert len(started) == 1 and counter.queued(led.schema())
    api.get("/v1/status")
    assert len(started) == 1 and len(counter._waiting) == 1  # queued once

    started[0]()  # the worker, run here: it counts the queue and exits
    assert {name for name, _ in scans} == {"records", "vectors"} and not counter.queued(led.schema())
    assert counter.counting == 0
    scans.clear()
    body = api.get("/v1/status").json()
    assert scans == [] and len(started) == 1  # served from the count, none queued within the interval
    assert body["counts"] == "cached" and body["records"] == EXACT and body["counted_at"]
    assert 0 <= body["counts_age_s"] < counter.interval and "records_estimate" not in body
    ann = body["ann_index"]
    assert (ann["vectors"], ann["retired"], ann["to_retire"]) == (200, 0, 20) and "approximate" not in ann


@pytest.fixture
def count_connection(monkeypatch):
    """The connection each `Ledger.status_counts` ran on: its timeouts, its search path, and the object."""
    seen = []
    original = Ledger.status_counts

    def capture(self, model):
        row = self.conn.execute("SELECT current_setting('statement_timeout') AS st, "
                                "current_setting('lock_timeout') AS lt, current_schemas(false) AS path").fetchone()
        seen.append({**row, "conn": self.conn})
        return original(self, model)
    monkeypatch.setattr(Ledger, "status_counts", capture)
    return seen


def test_the_background_count_runs_on_its_own_bounded_connection(led, api, scans, count_connection, monkeypatch):
    monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    assert api.get("/v1/status").json()["counts"] == "pending"
    for _ in range(200):
        body = api.get("/v1/status").json()
        if body["counts"] == "cached":
            break
        time.sleep(0.05)
    assert body["counts"] == "cached" and body["records"] == EXACT
    assert {thread for _, thread in scans} == {"status-counts"}
    [seen] = count_connection
    assert (seen["st"], seen["lt"], seen["path"][0]) == ("1min", "5s", led.schema())
    assert seen["conn"].closed  # its own direct connection, closed after the count: never one of the pool's


def test_a_higher_operator_statement_timeout_wins(led, count_connection, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_STATEMENT_TIMEOUT", "120")
    monkeypatch.setenv("RECEIPTDB_LOCK_TIMEOUT", "1")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as client:
        client.app.state.status_counts._count(led.schema(), EMB.model)
    [seen] = count_connection
    assert (seen["st"], seen["lt"]) == ("2min", "5s")


def test_a_dropped_tenant_is_never_created_again(led, api):
    gone = led.schema() + "_gone"
    counter = api.app.state.status_counts
    started = []
    counter._start = started.append
    assert counter.cached(gone, "m") == (None, None, None)
    counter._cache[(gone, "m")] = {"at": 0.0, "value": {"stale": True}}  # as if counted before its drop
    started[0]()
    assert led.conn.execute("SELECT to_regnamespace(%s) AS n", (gone,)).fetchone()["n"] is None
    assert (gone, "m") not in counter._cache and not counter.queued(gone)


@pytest.fixture
def fresh():
    try:
        ledger = Ledger.connect(schema=SCHEMA + "_fresh")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    ledger.conn.execute("ANALYZE records; ANALYZE vectors")  # reltuples 0: analysed empty
    yield ledger
    ledger.close()


def _load(ledger, chunks=50):
    src = ledger.put_source("text", "doc://1", {"trust": "verified", "license": "internal"})
    for c in range(chunks):
        ledger.derive("chunk", f"item{c}", [src], "split@1")


def test_pending_never_reports_zero_for_rows_present(fresh):
    _load(fresh)
    estimate = fresh.row_estimates()["records"]
    # an estimate, never 0: autoanalyze can count the table mid-load, and the inserts' counts reach n_live_tup at most
    # once a second, so it can be below the 51 rows present (GH-16's flake: 31, 33, 46 of 51)
    assert estimate is None or 1 <= estimate <= 51


def test_the_estimate_reads_each_statistic_in_turn(fresh):
    """Each branch of `_row_estimate` against a real table, with the statistics forced, not raced: autovacuum off on
    records, the backend's counts flushed and reset by hand."""
    fresh.conn.execute("ALTER TABLE records SET (autovacuum_enabled = off)")
    assert fresh.row_estimates()["records"] == 0  # analysed empty, no pages: empty, exactly
    _load(fresh)
    fresh.conn.execute("SELECT pg_stat_force_next_flush()")  # this backend's inserts, in n_live_tup
    assert fresh.row_estimates()["records"] == 51  # reltuples 0 (analysed empty): the live tuples
    fresh.conn.execute("SELECT pg_stat_reset_single_table_counters('records'::regclass)")
    assert fresh.row_estimates()["records"] is None  # reltuples 0, no live count, pages: unknown, never 0
    fresh.conn.execute("ANALYZE records")
    assert fresh.row_estimates()["records"] == 51  # reltuples


def test_a_truncated_table_is_not_estimated_at_its_old_size(fresh):
    """Just after a TRUNCATE (`_truncate_vectors`) reltuples is -1 but n_live_tup still has the old table's rows until
    the truncating backend's counts arrive: forced here by reading inside the truncating transaction, where no counts
    are sent. The new table's pages bound the estimate."""
    fresh.conn.execute("ALTER TABLE vectors SET (autovacuum_enabled = off)")
    src = fresh.put_source("text", "doc://1", {"trust": "verified", "license": "internal"})
    rids = [fresh.derive("chunk", f"item{c}", [src], "split@1") for c in range(600)]
    for rid in rids:
        fresh.embed(rid, EMB)
    fresh.conn.execute("SELECT pg_stat_force_next_flush()")
    assert fresh.row_estimates()["vectors"] == 600  # the live tuples (reltuples 0: analysed empty)
    with fresh.conn.transaction(force_rollback=True):
        fresh.conn.execute("CREATE TEMP TABLE kept ON COMMIT DROP AS SELECT * FROM vectors LIMIT 3")
        fresh.conn.execute("TRUNCATE vectors")
        fresh.conn.execute("INSERT INTO vectors SELECT * FROM kept")  # a rebuild's first rows
        row = fresh.conn.execute("SELECT reltuples, pg_stat_get_live_tuples('vectors'::regclass) AS live, "
                                 "pg_relation_size('vectors') AS bytes FROM pg_class WHERE oid = 'vectors'::regclass"
                                 ).fetchone()
        assert row["reltuples"] < 0 and row["live"] == 600 and 0 < row["bytes"] <= 8192  # the state, as forced
        assert 3 <= fresh.row_estimates()["vectors"] <= 291  # one page's most, not the old 600


@pytest.mark.parametrize("reltuples, live, nbytes, expected", [
    (0.4, 0, 8192, 1),  # VACUUM's extrapolated fraction: rounded up, never truncated to 0
    (51.0, 31, 16384, 51), (0.0, 31, 16384, 31), (-1.0, 7, 8192, 7),  # reltuples first, then the live tuples
    (-1.0, 600, 8192, 291), (-1.0, 10_000, 3 * 8192, 873),  # live tuples past what the pages hold: a TRUNCATE's
    (5000.0, 0, 8192, 291), (5000.0, 5000, 2 * 8192, 582),  # reltuples past them too
    (0.0, 0, 16384, None), (-1.0, None, 8192, None),  # pages but no statistic: unknown
    (0.0, 0, 0, 0), (-1.0, None, 0, 0), (-1.0, 600, 0, 0), (51.0, 51, 0, 0),  # no pages: empty, whatever the stats
])
def test_the_estimate_is_zero_only_for_a_table_with_no_pages(reltuples, live, nbytes, expected):
    assert ledger_mod._row_estimate(reltuples, live, nbytes) == expected


LOCKS = {"vectors": "TRUNCATE vectors",  # `_truncate_vectors` inside a caller's transaction
         "records": "LOCK TABLE records IN ACCESS EXCLUSIVE MODE",  # a migration's ALTER, say
         "settings": "LOCK TABLE settings IN ACCESS EXCLUSIVE MODE",
         "schema_versions": "LOCK TABLE schema_versions IN ACCESS EXCLUSIVE MODE"}  # a migration under way


@contextlib.contextmanager
def _locked(led, table="vectors"):
    """Another session's ACCESS EXCLUSIVE lock on `table`, uncommitted, held for the block."""
    hold = psycopg.connect(led.conn.info.dsn, password=led.conn.info.password)
    try:
        hold.execute(psycopg.sql.SQL("SET search_path = {}").format(psycopg.sql.Identifier(led.schema())))
        hold.execute(LOCKS[table])
        yield
    finally:
        hold.rollback()
        hold.close()


def _timed(fn):
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        start = time.monotonic()
        result = pool.submit(fn).result(timeout=30)  # a wait the lock would bound only by statement_timeout
        return result, time.monotonic() - start


@pytest.fixture(params=[False, True], ids=["no-index", "ready-index"])
def indexed(request, led):
    if request.param:
        led.create_ann_index(led.active_model())
        assert led.ann_index_state()["state"] == "ready"
    return request.param


@pytest.mark.parametrize("table", ["vectors", "records", "settings", "schema_versions"])
@pytest.mark.parametrize("large", [False, True], ids=["small", "large"])
def test_status_never_waits_for_a_lock(led, api, indexed, monkeypatch, table, large):
    """A table locked by another session (a TRUNCATE of vectors under way, a migration): /v1/status answers 200 at
    once, whether the ledger is counted inline (small) or estimated (past COUNT_EXACT_BYTES), with or without a ready
    index, and what needs the locked table is None or `unknown`."""
    if large:
        monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    counter = api.app.state.status_counts
    monkeypatch.setattr(counter, "_start", lambda target: None)  # no background count: it has its own bounded wait
    api.get("/v1/status")  # the app warm: the timing below is the lock's
    with _locked(led, table):
        response, took = _timed(lambda: api.get("/v1/status"))
    assert response.status_code == 200 and took < 4.0, (response.status_code, took)
    body, unlocked = response.json(), "ready" if indexed else "missing"
    ann = body["ann_index"]
    if table == "vectors":
        assert body["counts"] == "pending" and body["records"] == {} and body["records_estimate"] is not None
        assert ann["vectors"] is None and ann["needed"] is None
        assert ann["state"] == ("unknown" if indexed else "missing")  # the index's expressions lock its table
    elif table == "records":
        assert body["counts"] == "pending" and body["records_estimate"] is None and ann["state"] == unlocked
        assert body["queues"]["scanner_held_oldest_seconds"] is None  # the held records' age: records locked
    elif table == "settings":
        assert body["active_embedding_model"] is None and ann["state"] == "unknown" and ann["needed"] is None
    else:
        assert body["schema_version"] > 0 and ann["state"] == unlocked  # the version last read here
    if indexed and table not in ("settings", "vectors"):
        assert ann["index_bytes"] > 0


@pytest.mark.parametrize("table", ["vectors", "records", "settings", "schema_versions"])
def test_ready_never_waits_for_a_lock(led, api, indexed, table):
    api.get("/ready")  # its version read once: a migration's lock then serves it
    with _locked(led, table):
        response, took = _timed(lambda: api.get("/ready"))
    assert response.status_code == 200 and took < 4.0, (response.status_code, took)
    body = response.json()
    assert body["ok"] is True and body["schema_version"] > 0
    state = {"vectors": "unknown" if indexed else "missing", "settings": "unknown"}.get(
        table, "ready" if indexed else "missing")
    assert body["ann_index"]["state"] == state
    if table in ("vectors", "settings"):
        assert body["ann_index"]["needed"] is None


def test_ready_before_any_version_read_and_a_stopped_database_are_not_ready(led, api, monkeypatch):
    with _locked(led, "schema_versions"):  # no version read yet in this process: unknown, not ready, at once
        response, took = _timed(lambda: api.get("/ready"))
    assert response.status_code == 503 and took < 4.0
    assert api.get("/ready").status_code == 200

    @contextlib.contextmanager
    def stopped(*a, **k):
        raise psycopg.OperationalError("connection refused: the database is stopped")
        yield
    monkeypatch.setattr(api.app.state.pool, "connection", stopped)
    response = api.get("/ready")
    assert response.status_code == 503 and response.json()["ok"] is False


def test_a_cold_status_under_a_migration_lock_says_how_long_it_waited(led):
    """No version read yet in this process and `schema_versions` locked: 503 at once, saying the wait it took, not
    RECEIPTDB_LOCK_TIMEOUT's."""
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as client, _locked(led, "schema_versions"):
        response, took = _timed(lambda: client.get("/v1/status", headers={"Authorization": "Bearer k"}))
    assert response.status_code == 503 and took < 4.0
    waited = float(response.json()["detail"].split("waited ")[1].split(" s")[0])
    assert waited <= round(took, 1) + 0.1 and "RECEIPTDB_LOCK_TIMEOUT is" in response.json()["detail"]  # to 0.1 s


@pytest.fixture(params=["direct", "pgbouncer"])
def gone_api(request, led, monkeypatch):
    """/v1/status's app on the suite's database, or behind a real PgBouncer in transaction mode (where a statement
    after its backend died reaches another server, outside the transaction: InternalError, not a lost connection)."""
    if request.param == "direct":
        with TestClient(create_app(schema=SCHEMA, api_key="k")) as client:
            client.headers["Authorization"] = "Bearer k"
            yield client
        return
    import os

    from tests.helpers import DIRECT_DSN
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    with TestClient(create_app(dsn=pooled, schema=SCHEMA, api_key="k")) as client:
        client.headers["Authorization"] = "Bearer k"
        yield client


@pytest.mark.parametrize("where", ["fast", "careful"])
def test_a_backend_gone_mid_status_is_503_never_500(gone_api, monkeypatch, where):
    """The request's backend terminated mid-status (a shutdown, a failover, `pg_terminate_backend`): whatever error
    the next statement raises (AdminShutdown, or behind a transaction pooler InternalError on the SAVEPOINT or its
    ROLLBACK, sent to a server that never saw the transaction), status answers 503 "unavailable", never 500. `where`:
    in the first pass, or in the second, after a lock sent it there."""
    terminate = []

    def operational_stats(self, dsr=True, bounded=False):
        if threading.current_thread().name == "receiptdb-metrics-sampler":  # the /metrics sample's (GH-4 4a), not status's
            return real(self, dsr=dsr, bounded=bounded)
        if not terminate:
            terminate.append(1)
            if where == "careful":
                raise psycopg.errors.LockNotAvailable("a lock: the second pass")
            self.conn.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        if where == "careful" and len(terminate) == 1:
            terminate.append(2)
            self.conn.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        return {}
    real = Ledger.operational_stats
    monkeypatch.setattr(Ledger, "operational_stats", operational_stats)
    response = gone_api.get("/v1/status")
    assert response.status_code == 503 and response.json()["error"] == "Unavailable", response.text
    monkeypatch.setattr(Ledger, "operational_stats", real)
    for _ in range(20):  # the pool replaces the connection
        if (response := gone_api.get("/v1/status")).status_code == 200:
            break
        time.sleep(0.1)
    assert response.status_code == 200


def _shutdown_then(error):
    try:
        raise psycopg.errors.AdminShutdown("terminating connection due to administrator command")
    except psycopg.Error:
        raise error  # raised while the shutdown was handled, as a savepoint's ROLLBACK is: its __context__


@pytest.mark.parametrize("raised, code", [
    (lambda: (_ for _ in ()).throw(psycopg.errors.NoActiveSqlTransaction("SAVEPOINT can only be used in transaction "
                                                                         "blocks")), 503),  # another server's answer
    (lambda: _shutdown_then(psycopg.errors.InternalError_("the shutdown's aftermath")), 503),
    (lambda: (_ for _ in ()).throw(psycopg.errors.InternalError_("a bug of ours, nothing went away")), 500),
], ids=["no-active-transaction", "after-a-shutdown", "unrelated"])
def test_an_error_of_the_database_going_away_is_503(api, monkeypatch, raised, code):
    """The errors a shutdown leaves behind a transaction pooler (seen by Fable: InternalError on lock_bounded's
    SAVEPOINT as PostgreSQL shut down) are 503 "unavailable"; an InternalError with no such cause stays a 500."""
    monkeypatch.setattr(Ledger, "operational_stats", lambda self, dsr=True, bounded=False: raised())
    from fastapi.testclient import TestClient as Client
    with Client(api.app, raise_server_exceptions=False) as client:
        response = client.get("/v1/status", headers={"Authorization": "Bearer k"})
    assert response.status_code == code, response.text


def test_the_lock_wait_is_the_callers_again_after(led):
    led.conn.execute("SET lock_timeout = '7s'")
    with led.short_lock_wait():
        assert led.conn.execute("SELECT current_setting('lock_timeout') AS t").fetchone()["t"] == "100ms"
    assert led.conn.execute("SELECT current_setting('lock_timeout') AS t").fetchone()["t"] == "7s"
    led.conn.execute("SET lock_timeout = '20ms'")  # a shorter one stays
    with led.short_lock_wait():
        assert led.conn.execute("SELECT current_setting('lock_timeout') AS t").fetchone()["t"] == "20ms"
    led.conn.execute("RESET lock_timeout")


def test_counts_refresh_only_when_polled_past_the_interval():
    now = [0.0]
    started, counted = [], []
    counter = StatusCounts(300, lambda schema, model: counted.append(schema) or {"n": len(counted)},
                           start=started.append, clock=lambda: now[0])
    assert counter.cached("a", "m") == (None, None, None) and len(started) == 1
    assert counter.cached("a", "m") == (None, None, None) and len(counter._waiting) == 1  # queued once
    assert counter.cached("b", "m") == (None, None, None) and len(counter._waiting) == 2
    assert len(started) == 1  # one worker (the default) for both
    started[0]()
    assert counted == ["a", "b"] and counter.counting == 0
    now[0] = 100.0
    assert counter.cached("a", "m") == ({"n": 1}, 100.0, None) and len(started) == 1
    now[0] = 10_000.0  # long past the interval, and nobody polled: nothing ran
    assert counted == ["a", "b"] and len(started) == 1
    assert counter.cached("a", "m") == ({"n": 1}, 10_000.0, None) and len(started) == 2  # served; the next queued


def test_many_schemas_never_count_more_than_the_workers_at_once():
    for workers in (1, 2):
        lock, release = threading.Lock(), threading.Event()
        state = {"now": 0, "most": 0, "done": 0}

        def count(schema, model):
            with lock:
                state["now"] += 1
                state["most"] = max(state["most"], state["now"])
            release.wait(10)
            with lock:
                state["now"] -= 1
                state["done"] += 1
            return {}
        counter = StatusCounts(300, count, workers=workers)
        for i in range(50):
            counter.cached(f"t{i}", "m")
        assert counter.counting == workers and len(counter._waiting) >= 50 - workers
        release.set()
        for _ in range(400):
            if state["done"] == 50:
                break
            time.sleep(0.01)
        assert state["done"] == 50 and 1 <= state["most"] <= workers


def test_a_worker_that_fails_to_start_wedges_nothing():
    attempts = []

    def start(target):
        attempts.append(target)
        if len(attempts) == 1:
            raise RuntimeError("can't start new thread")
    counter = StatusCounts(300, lambda schema, model: {"n": 1}, start=start)
    counter.cached("a", None)
    assert counter.counting == 0 and counter.queued("a")  # still queued, no slot held
    counter.cached("a", None)  # the next call starts the worker
    attempts[1]()
    assert counter.cached("a", None)[0] == {"n": 1}


def test_a_failed_count_is_reported_and_not_retried_on_every_call():
    now = [0.0]
    started = []

    def fail(schema, model):
        raise RuntimeError("database gone")
    counter = StatusCounts(300, fail, start=started.append, clock=lambda: now[0])
    counter.cached("a", None)
    started[0]()
    assert not counter.queued("a")
    now[0] = 30.0
    _, _, error = counter.cached("a", None)
    assert error["error"] == "RuntimeError: database gone" and error["at"]
    assert len(counter._waiting) == 0
    now[0] = 61.0
    counter.cached("a", None)
    assert len(counter._waiting) == 1


def test_a_failed_count_is_reported_to_the_deployment(led, api, monkeypatch):
    monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    counter = api.app.state.status_counts
    counter._errors[(led.schema(), EMB.model)] = {"at": "2026-12-03T00:00:00+00:00", "error": "OperationalError: x"}
    counter._start = lambda target: None
    assert api.get("/v1/status").json()["counts_error"]["error"] == "OperationalError: x"  # the deployment's caller


def test_the_index_needed_count_stops_at_the_threshold(led):
    plan = led.conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + ledger_mod._INDEX_NEEDED_SQL,
                            (EMB.model, 50)).fetchone()["QUERY PLAN"][0]["Plan"]

    def nodes(node):
        yield node
        for child in node.get("Plans", ()):
            yield from nodes(child)
    limit = next(n for n in nodes(plan) if n["Node Type"] == "Limit")
    assert int(limit["Plans"][0]["Actual Rows"]) == 50  # the scan under it stopped at 50 of the 200 vectors
    assert led.conn.execute(ledger_mod._INDEX_NEEDED_SQL, (EMB.model, 50)).fetchone()["n"] == 50


def test_ready_counts_nothing(api, scans):
    ready = api.get("/ready").json()["ann_index"]
    assert ready["state"] == "missing" and not {"vectors", "retired", "to_retire", "approximate"} & set(ready)
    assert scans == []


def test_pending_vectors_is_the_whole_tables_estimate(led, api, monkeypatch):
    """With a ready index for one model and vectors of another, pending `vectors` is the table's estimate (every
    model's: 380), never the index's own (200): one source, as the field says."""
    other = HashEmbedder("hash-other@v1", dim=16)
    for r in led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND status = 'active'").fetchall():
        led.embed(r["id"], other)
    assert led.create_ann_index(EMB.model)["state"] == "ready"
    led.conn.execute("ANALYZE records; ANALYZE vectors")
    monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    api.app.state.status_counts._start = lambda target: None
    ann = api.get("/v1/status").json()["ann_index"]
    assert ann["state"] == "ready" and ann["vectors_estimate"] == 200
    assert ann["vectors"] == 380 and ann["approximate"] is True and not {"retired", "to_retire"} & set(ann)


def test_pending_says_null_when_the_planner_has_no_estimate(api, monkeypatch):
    monkeypatch.setattr(ledger_mod, "COUNT_EXACT_BYTES", 0)
    monkeypatch.setattr(Ledger, "row_estimates", lambda self: {"records": None, "vectors": None})
    api.app.state.status_counts._start = lambda target: None
    body = api.get("/v1/status").json()
    assert body["counts"] == "pending" and body["records_estimate"] is None and body["ann_index"]["vectors"] is None


def test_entries_nobody_asks_for_are_evicted_but_queued_ones_stay():
    now = [0.0]
    started = []
    counter = StatusCounts(300, lambda schema, model: {"n": 1}, start=started.append, clock=lambda: now[0])
    counter.cached("old", "m")
    started.pop()()
    assert ("old", "m") in counter._cache
    now[0] = 3000.0  # within the horizon (ten intervals, at least an hour): kept
    counter.cached("busy", "m")  # queued, its worker not run
    assert ("old", "m") in counter._cache
    now[0] = 7000.0  # "old" last asked 7,000 s ago, "busy" 4,000 s ago but still queued
    counter.cached("other", "m")
    assert ("old", "m") not in counter._cache and ("old", "m") not in counter._asked
    assert ("busy", "m") in counter._asked and counter.queued("busy")
    now[0] = 7030.0  # within a minute of the last sweep: not swept again
    counter._asked[("stale", "m")] = 0.0
    counter.cached("other", "m")
    assert ("stale", "m") in counter._asked
    now[0] = 7061.0
    counter.cached("other", "m")
    assert ("stale", "m") not in counter._asked


def test_a_worker_ended_by_a_base_exception_gives_its_slot_back():
    started = []

    def count(schema, model):
        raise SystemExit("interpreter shutting down")
    counter = StatusCounts(300, count, start=started.append)
    counter.cached("a", None)
    assert counter.counting == 1
    with pytest.raises(SystemExit):
        started[0]()
    assert counter.counting == 0 and not counter.queued("a")
    counter.cached("a", None)
    assert len(started) == 2  # a new worker starts


def test_a_count_that_waited_then_failed_still_backs_off():
    now = [0.0]
    started = []

    def slow_failure(schema, model):
        now[0] = 100.0  # queued at 0, failed at 100
        raise RuntimeError("timeout")
    counter = StatusCounts(300, slow_failure, start=started.append, clock=lambda: now[0])
    counter.cached("a", None)
    started.pop()()
    now[0] = 130.0  # 130 s after queueing, 30 s after the failure: not yet
    counter.cached("a", None)
    assert not counter.queued("a")
    now[0] = 161.0
    counter.cached("a", None)
    assert counter.queued("a")
