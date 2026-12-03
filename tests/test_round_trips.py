"""Statements per operation (roadmap M1-19): each main endpoint has a round-trip budget, counted in-process
through the real app (cursor executes, COPY blocks, transaction begin/end; a pipeline block counts once).
A change that adds a query to a hot path fails here. `tests/hunt/probe_round_trips.py` prints the same
numbers with a cost estimate."""

import threading

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

import receiptdb.server as server  # noqa: E402
from receiptdb import HashEmbedder, Ledger, pooling  # noqa: E402
from tests.helpers import RoundTrips, wait_for  # noqa: E402

EMB = HashEmbedder()
SCHEMA = "receipt_test_round_trips"
H = {"Authorization": "Bearer k"}
L = {"trust": "verified", "license": "internal"}
COUNTER = RoundTrips().install()

# The budget is the count on 2026-09-30, after M1-19; tighten it when an operation gets cheaper. Every row −1 on 2026-10-30
# (M5-39: the pool pings a connection only after a second idle); the first request's −1 more on 2026-10-31, when the
# fixture took every connection out and back before counting (the ping depends on time, not on the request).
BUDGETS = {
    "POST /v1/sources": 7,  # 9 until 2026-10-05: the erased checks are one statement (AV-1); 8 until the ping left it
    "POST /v1/sources/batch (50 sources)": 11,  # M4-08: 50 one at a time are 400; +1 M5-43: the ACL index's merge
    # M5-29 (2026-10-31): a derive reads its inputs and its row in one statement, a batch of one new record is one
    # insert statement, a batch's vector check and stored rows are its inputs' read, its event and sealed read one.
    "POST /v1/records (one chunk)": 4,  # 5 until M5-29
    "POST /v1/embeddings (one vector)": 4,  # 12 until M5-29: no staging tables, COPYs or loose reads
    "POST /v1/records/batch (50 chunks)": 9,  # 10 until M5-29 (9 measured); +1 M5-43: the ACL index's merge
    "POST /v1/embeddings (50 vectors)": 10,  # 12 until M5-29; +1 M5-43: the ACL index's merge
    "POST /v1/search (vector)": 3,
    "POST /v1/search (hybrid)": 9,
    "POST /v1/search (vector, HNSW)": 5,  # 6 until 2026-10-30: the ping (M5-39); 1 with the defaults since 2026-11-05 (RECEIPTDB_SEARCH_FEWER_MESSAGES and RECEIPTDB_SEARCH_GENERIC_PLAN on; the prepare is in the pipeline) while the search's settings are cached, which a slow runner can outlast (a second), so the ceiling stays the off path's: 5, or 2 with RECEIPTDB_ANN_PIPELINE=on (M5-37)
    "POST /v1/answers": 9,  # +1 on 2026-10-01: answered_at from the database clock, not the replica's (M2-19); −1 M5-29
    "GET /v1/records/{id}": 1,
    "GET /v1/records/{id}/explain": 4,
    "GET /v1/records (list 50)": 1,
    "POST /v1/relabel": 19,  # +1 on 2026-09-30: ANALYZE of the staging table before the write-back (FB3-3); +1 the cascade ceiling (M1-06); M5-43's merge within it
    "POST /v1/retract": 9,  # +1 on 2026-09-30: the cascade ceiling (M1-06)
    "GET /v1/followups": 2,
    "GET /v1/events": 2,  # 2 until 0.5; the feed stamps positions first (ADR-0017, M2-14): one call, accepted
    # The `access_denied` event (M3-22) with `synchronous_commit = local` (FZ-4): one pipeline (`local_settings`), 4 until
    # 2026-12-01 (BEGIN, SET LOCAL, the INSERT, COMMIT); the auth check itself reads nothing
    "GET /v1/records/{id} (wrong key: 401)": 1,
}
# Under RECEIPTDB_POOLER=transaction a request is one transaction, so a cascade inside it is a savepoint: putting the
# request's statement_timeout back after the cascade's ceiling costs one more (CG-4, 2026-10-12; read in the same
# statement that raises it, so only the restore counts).
# The relabel's cascade restores it the same way: within its default budget's slack until M5-43's merge took the last
# round trip of it (18 → 19 measured), so it counts here too (CI's transaction leg, 23 against 22, 2026-11-02).
NESTED_CEILING = {"POST /v1/retract": 1, "POST /v1/relabel": 1}
# Inside the request's transaction the HNSW block is a savepoint block: the same four counts as the off path's, nothing
# extra (M5-37's pipeline, opt-in, runs only on an idle autocommit connection).
# The search routes under RECEIPTDB_POOLER=transaction (M6-34): no request transaction, each statement with the request's
# prelude in one pipeline, so no BEGIN, settings statement or COMMIT to allow for (+3 each until then). Measured
# 2026-11-09: the vector search 3, hybrid 8 (9 with the levers off), the indexed search 1 (2 with the levers off: the
# search's settings are read each time; the autocommit pipeline is taken whatever the switches say).
# Both switches are on by default since 2026-11-05: the allowances are the off path's, the larger, until re-measured.
POOLED_SEARCH = {"POST /v1/search (vector)": 3, "POST /v1/search (hybrid)": 9, "POST /v1/search (vector, HNSW)": 2}


@pytest.fixture(scope="module")
def measured(request):
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src0 = led.put_source("warm", "doc://warm", L)
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"warm {i}", "inputs": [src0], "transform": "t@1"}
                                    for i in range(50)]), EMB)
    led.close()
    results = {}
    with TestClient(server.create_app(schema=SCHEMA, api_key="k")) as api:
        # The counter counts every thread's statements, and the start prepares each ledger in the background
        # (M3-03): wait for that, or a slow runner counts it against whichever request is running (CI, 2026-10-03).
        wait_for(lambda: not any(t.name.startswith(("prepare-ledger", "ann-index-")) for t in threading.enumerate()),
                 "the server's background preparation to finish", timeout=30, interval=0.01)
        # And for the pool: the start's index check takes a connection before the first is ready, so the pool grows
        # by one, whose `configure` runs on the pool's worker and counted against the first request when it was
        # late (11 and 10 against 9, on one session-pooling leg each of two CI runs, 2026-10-03; G-16).
        wait_for(lambda: (stats := api.app.state.pool.get_stats())["pool_available"] >= stats["pool_size"],
                 "the server's pool to finish opening its connections", timeout=30, interval=0.01)
        # And for M5-39's ping, which depends on time, not on the request: a connection the pool never had back, or
        # one idle POOL_CHECK_IDLE or longer, is pinged at checkout, so a request that met one on a slow runner
        # counted it (11 against 10 for the batch of sources, one session-pooling leg, 2026-10-31). Every connection
        # goes out and back once, and the threshold is lifted while the requests are counted.
        pool = api.app.state.pool
        held = [pool.getconn() for _ in range(pool.get_stats()["pool_size"])]
        for conn in held:
            pool.putconn(conn)
        request.addfinalizer(lambda idle=pooling.POOL_CHECK_IDLE: setattr(pooling, "POOL_CHECK_IDLE", idle))
        pooling.POOL_CHECK_IDLE = 3600.0

        def post(path, body):
            r = api.post(path, json=body, headers=H)
            assert r.status_code == 200, (path, r.status_code, r.text[:300])
            return r.json()
        state = {}

        def refused():
            r = api.get(f"/v1/records/{state['c1']}", headers={"Authorization": "Bearer wrong"})
            assert r.status_code == 401, (r.status_code, r.text[:300])
        ops = [
            ("POST /v1/sources", lambda: state.update(src=post("/v1/sources", {"uri": "doc://a", "text": "alpha doc", "labels": L})["id"])),
            ("POST /v1/sources/batch (50 sources)", lambda: post("/v1/sources/batch", {"items": [
                {"uri": f"doc://batch/{i}", "text": f"batch doc {i}", "labels": L} for i in range(50)]})),
            ("POST /v1/records (one chunk)", lambda: state.update(c1=post("/v1/records", {"kind": "chunk", "payload": "alpha one",
                                                                                           "inputs": [state["src"]], "transform": "t@1"})["id"])),
            ("POST /v1/embeddings (one vector)", lambda: post("/v1/embeddings", {"model": EMB.model, "items": [
                {"record_id": state["c1"], "vector": EMB.embed("alpha one")}]})),
            ("POST /v1/records/batch (50 chunks)", lambda: state.update(batch=post("/v1/records/batch", {"items": [
                {"kind": "chunk", "payload": f"alpha {i}", "inputs": [state["src"]], "transform": "t@1"} for i in range(50)]})["ids"])),
            ("POST /v1/embeddings (50 vectors)", lambda: post("/v1/embeddings", {"model": EMB.model, "items": [
                {"record_id": i, "vector": EMB.embed(f"alpha {n}")} for n, i in enumerate(state["batch"])]})),
            ("POST /v1/search (vector)", lambda: post("/v1/search", {"vector": EMB.embed("alpha"), "model": EMB.model, "k": 5})),
            ("POST /v1/search (hybrid)", lambda: post("/v1/search", {"vector": EMB.embed("alpha"), "model": EMB.model, "k": 5,
                                                                      "query": "alpha", "mode": "hybrid"})),
            ("POST /v1/answers", lambda: state.update(ans=post("/v1/answers", {"question": "q", "answer": "a", "transform": "a@1",
                                                                                "inputs": state["batch"][:2]})["id"])),
            ("GET /v1/records/{id}", lambda: api.get(f"/v1/records/{state['c1']}", headers=H).json()),
            ("GET /v1/records/{id}/explain", lambda: api.get(f"/v1/records/{state['ans']}/explain", headers=H).json()),
            ("GET /v1/records (list 50)", lambda: api.get("/v1/records", params={"limit": 50}, headers=H).json()),
            ("POST /v1/relabel", lambda: post("/v1/relabel", {"uri": "doc://a", "labels": {"readers": ["group:x"]}, "reason": "r"})),
            ("POST /v1/retract", lambda: post("/v1/retract", {"uri": "doc://a", "reason": "r"})),
            ("GET /v1/followups", lambda: api.get("/v1/followups", headers=H).json()),
            ("GET /v1/events", lambda: api.get("/v1/events", headers=H).json()),
            ("GET /v1/records/{id} (wrong key: 401)", refused),
        ]
        for name, fn in ops:
            _, n, repeated = COUNTER.measure(fn)
            results[name] = (n, repeated)
        denials = Ledger.connect(schema=SCHEMA)
        try:  # the refusal's count is its event's: written, or the budget would pass on nothing
            assert denials.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'access_denied'").fetchone()["n"] == 1
        finally:
            denials.close()
        # The indexed path (M5-37): the warm corpus indexed, and counted as "many" so the search walks the index.
        import receiptdb.ledger as ledger_mod
        led = Ledger.connect(schema=SCHEMA)
        led.create_ann_index(EMB.model, EMB.dim)
        led.close()
        saved, ledger_mod.SELECTIVE_ROWS = ledger_mod.SELECTIVE_ROWS, 10
        ledger_mod._SELECTIVE_CACHE.clear()
        try:
            hnsw = lambda: post("/v1/search", {"vector": EMB.embed("alpha"), "model": EMB.model, "k": 5})  # noqa: E731
            hnsw()  # the count of readable embeddings, once a minute: not the search's
            _, n, repeated = COUNTER.measure(hnsw)
            results["POST /v1/search (vector, HNSW)"] = (n, repeated)
        finally:
            ledger_mod.SELECTIVE_ROWS = saved
            ledger_mod._SELECTIVE_CACHE.clear()
    return results


@pytest.mark.parametrize("operation", list(BUDGETS))
@pytest.mark.timing
def test_round_trips_within_budget(measured, operation):
    from receiptdb import pooling
    n, repeated = measured[operation]
    # RECEIPTDB_POOLER=transaction (M1-01): each request is one transaction, BEGIN + SET LOCAL + COMMIT; a search
    # none (M6-34).
    budget = BUDGETS[operation] + (3 + NESTED_CEILING.get(operation, 0) if pooling.transaction_mode() else 0)
    if pooling.transaction_mode() and operation in POOLED_SEARCH:
        budget = POOLED_SEARCH[operation]
    assert n <= budget, f"{operation}: {n} round trips, budget {budget}"
    assert not repeated, f"{operation}: a statement runs per item: {repeated}"


def test_the_incarnation_watchs_read_is_one_statement(monkeypatch):
    """M5-10: the watch's read of the database's incarnation, every RECEIPTDB_INCARNATION_CHECK_SECONDS, is one
    statement; behind RECEIPTDB_POOLER=transaction four round trips (BEGIN, the transaction's settings, it, COMMIT).
    Counted on the caller's thread: RoundTrips leaves the watch's own thread out of the requests' counts."""
    try:
        led = Ledger.connect(schema=SCHEMA + "_watch")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    led.close()
    monkeypatch.setattr(pooling, "POOL_CHECK_IDLE", 3600.0)  # no ping at checkout: the ping depends on time (M5-39)
    with TestClient(server.create_app(schema=SCHEMA + "_watch", api_key="k")) as api:
        watch = api.app.state.incarnation_watch
        import threading
        from tests.helpers import wait_for  # the start's preparation of the ledger writes `settings` on its own thread,
        wait_for(lambda: not any(t.name == "prepare-ledger" and t.is_alive() for t in threading.enumerate()),
                 "the start's preparation of the ledger")  # which the counter would see during the measure
        first = watch.check()  # claims the marker if it is empty
        got, n, _ = COUNTER.measure(watch.check)
        pings = COUNTER.sql.get("", 0)  # the pool's ping of a connection it opened meanwhile, never returned yet (M5-39):
    n -= pings                         # a cost of the connection's first checkout, not of the watch's read
    assert got == first and n == (4 if pooling.transaction_mode() else 1), (n, pings)


def test_an_indexed_search_on_the_wire(monkeypatch):
    """M5-37, counted on the wire (a relay): the settings and the indexed search in one round trip on an autocommit
    connection (RECEIPTDB_ANN_PIPELINE=on), against four for the transaction block (the default); the settings read
    one; the pool's ping one. RECEIPTDB_SEARCH_FEWER_MESSAGES (on by default since 2026-11-05) is off here, whatever
    the suite runs with (tests/test_search_fewer_messages.py counts it on)."""
    import os

    import receiptdb.ledger as ledger_mod
    monkeypatch.setenv("RECEIPTDB_SEARCH_FEWER_MESSAGES", "off")
    ledger_mod._fewer_messages.cache_clear()
    monkeypatch.setattr(ledger_mod, "_fewer_messages", lambda: False)
    from psycopg_pool import ConnectionPool
    from tests.helpers import WireRelay
    relay = WireRelay()
    try:
        led = Ledger.connect(relay.dsn(), schema=SCHEMA + "_wire")
    except psycopg.OperationalError:
        relay.close()
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
        src = led.put_source("w", "doc://w", L)
        led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"wire {i}", "inputs": [src], "transform": "t@1"}
                                        for i in range(30)]), EMB)
        led.create_ann_index(EMB.model, EMB.dim)
        statement = "SELECT 1 AS x FROM vectors v ORDER BY v.embedding::halfvec(%(d)s) <=> %(q)s::halfvec(%(d)s) LIMIT 5"  # noqa: E501
        statement = statement.replace("%(d)s", str(EMB.dim))
        params = {"q": ledger_mod._vec(EMB.embed("wire"))}
        assert relay.measure(lambda: led._ann_rows(statement, params, 40)) == 4
        os.environ["RECEIPTDB_ANN_PIPELINE"] = "on"
        try:
            assert relay.measure(lambda: led._ann_rows(statement, params, 40)) == 1
        finally:
            del os.environ["RECEIPTDB_ANN_PIPELINE"]
        assert relay.measure(lambda: led.conn.execute("SELECT key, value FROM settings WHERE key = ANY(%s)",
                                                      (["a", "b", "c", "d", "e"],)).fetchall()) == 1
        assert relay.measure(lambda: ConnectionPool.check_connection(led.conn)) == 1
    finally:
        led.close()
        relay.close()


def test_a_write_on_the_wire():
    """M5-29, counted on the wire (a relay), fresh records each call: `derive` is four round trips (the transaction,
    its one read, its insert, the commit), and so are a `derive_many` of one new embedding and `put_embedding` (20
    for the API's pair of a chunk and its vector before, 8 now)."""
    import itertools

    from tests.helpers import WireRelay
    relay = WireRelay()
    try:
        led = Ledger.connect(relay.dsn(), schema=SCHEMA + "_write_wire")
    except psycopg.OperationalError:
        relay.close()
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
        src = led.put_source("w", "doc://w", L)
        n = itertools.count()
        chunk = lambda: led.derive("chunk", f"wire {next(n)}", [src], "t@1")  # noqa: E731
        chunks = iter([chunk() for _ in range(32)])

        def one():
            c = next(chunks)
            led.derive_many([{"kind": "embedding", "payload": "", "inputs": [c], "transform": f"embed:{EMB.model}",
                              "embedding": EMB.embed(c), "embedding_model": EMB.model}])

        def put():
            c = next(chunks)
            led.put_embedding(c, EMB.embed(c), EMB.model)
        assert relay.measure(chunk) == 4
        assert relay.measure(one) == 4
        assert relay.measure(put) == 4
    finally:
        led.close()
        relay.close()


@pytest.mark.parametrize("through", ["direct", "pgbouncer-transaction"])
def test_transaction_local_settings_on_the_wire(through):
    """`ledger.local_settings` (the class of `rows_jit_off`): a setting and the statement it is for in one round trip,
    no transaction opened, outside a transaction and inside the caller's. The setting reaches the statement and, outside
    a transaction, ends with it (through a transaction-mode PgBouncer too, whose next statement may reach another
    backend). Against it, the shape it replaced: a transaction of its own, in a pipeline or not, is four (BEGIN, SET
    LOCAL, the statement, COMMIT); psycopg syncs on entering and leaving its block in a pipeline."""
    import os

    from receiptdb.ledger import local_settings
    from tests.helpers import DSN, WireRelay
    dsn = DSN if through == "direct" else os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not dsn:
        pytest.skip("no transaction-mode PgBouncer: set RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    relay = WireRelay(dsn)
    try:
        conn = psycopg.connect(relay.dsn(), autocommit=True, prepare_threshold=None)
    except psycopg.OperationalError:
        relay.close()
        pytest.skip("Postgres not running; `make up`")
    show = "SELECT current_setting('jit') AS jit, current_setting('synchronous_commit') AS sc"
    try:
        before = conn.execute(show).fetchone()
        assert before != ("off", "local")

        def local():
            with local_settings(conn, (("jit", "off"), ("synchronous_commit", "local"))):
                cur = conn.execute(show)
            return cur.fetchone()
        assert local() == ("off", "local")
        assert conn.execute(show).fetchone() == before  # ended with the statement's implicit transaction
        assert relay.measure(local) == 1

        def own_transaction():
            with conn.pipeline(), conn.transaction():
                conn.execute("SELECT set_config('jit', 'off', true)")
                cur = conn.execute(show)
            return cur.fetchone()
        assert relay.measure(own_transaction) == 4
        with conn.transaction():  # inside the caller's: still one, and the setting lasts until that ends
            assert local() == ("off", "local")
            assert conn.execute(show).fetchone() == ("off", "local")
            assert relay.measure(local) == 1
        assert conn.execute(show).fetchone() == before
    finally:
        conn.close()
        relay.close()


def test_local_settings_commit_locally_on_a_primary_without_its_synchronous_standby():
    """FZ-4's `access_denied` event through `local_settings`: `synchronous_commit = local` reaches the commit of the
    implicit transaction the pipeline's Sync ends, so on a primary whose `synchronous_standby_names` names a standby that
    isn't there (RECEIPTDB_TEST_SYNC_STANDBY_DSN, as `tests/test_webhooks.py`'s fence) the write returns at once, and so
    does the caller's transaction it is set in (the denial's behind RECEIPTDB_POOLER=transaction), where the same
    INSERT alone, on the same session afterwards, waits at its commit: the setting ended with each transaction, and
    with a statement that failed."""
    import os
    import threading
    import time

    from psycopg import sql
    from psycopg.rows import dict_row

    from receiptdb.ledger import local_settings
    dsn = os.environ.get("RECEIPTDB_TEST_SYNC_STANDBY_DSN")
    if not dsn:
        pytest.skip("no primary waiting on a missing synchronous standby: RECEIPTDB_TEST_SYNC_STANDBY_DSN names one")
    schema = "receipt_test_local_settings_sync"
    admin = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)
    admin.execute("SET synchronous_commit = local")  # its own writes don't wait for the standby
    admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {0} CASCADE; CREATE SCHEMA {0}; CREATE TABLE {0}.t (n int)").format(
        sql.Identifier(schema)))
    insert = sql.SQL("INSERT INTO {}.t VALUES (%s)").format(sql.Identifier(schema))
    conn = psycopg.connect(dsn, autocommit=True)
    try:
        assert conn.execute("SHOW synchronous_commit").fetchone()[0] == "on"

        def returns(fn, within):
            done = threading.Event()
            threading.Thread(target=lambda: (fn(), done.set()), daemon=True).start()
            return done.wait(within)

        def local(n):
            with local_settings(conn, (("synchronous_commit", "local"),)):
                conn.execute(insert, (n,))

        def committed():
            return [r["n"] for r in admin.execute(sql.SQL("SELECT n FROM {}.t ORDER BY n").format(sql.Identifier(schema)))]
        assert returns(lambda: local(1), 10), "the local commit waited for the standby"
        assert committed() == [1]
        assert conn.execute("SHOW synchronous_commit").fetchone()[0] == "on"  # ended with the implicit transaction

        def in_a_transaction():  # behind RECEIPTDB_POOLER=transaction: the denial's connection is scoped in one
            with conn.transaction():
                conn.execute("SELECT set_config('search_path', 'public', true)")
                local(2)
        assert returns(in_a_transaction, 10), "the caller's transaction, set local inside, waited at its COMMIT"
        assert committed() == [1, 2]
        with pytest.raises(psycopg.errors.DivisionByZero):  # the setting made, the statement failed: nothing is left
            with local_settings(conn, (("synchronous_commit", "local"),)):
                conn.execute("SELECT 1 / 0")
        assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert conn.execute("SHOW synchronous_commit").fetchone()[0] == "on"
        # The control, on the session that made the three above: its next INSERT alone waits at its commit, so the
        # standby is missing and nothing of the setting stayed with the session
        assert not returns(lambda: conn.execute(insert, (3,)), 2), "a commit without the setting didn't wait"
        admin.execute("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep'")
        deadline = time.monotonic() + 10  # a cancelled wait returns, committed locally, with a WARNING
        while committed() != [1, 2, 3]:
            assert time.monotonic() < deadline, committed()
            time.sleep(0.05)
    finally:
        conn.close()
        admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        admin.close()
