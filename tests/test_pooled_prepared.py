"""M6-34 (b): prepared statements behind a transaction pooler that tracks them (RECEIPTDB_POOLER_PREPARED=on).

What must hold: through PgBouncer with `max_prepared_statements` above 0, a search is prepared under one generic plan,
tenants' searches over a pool larger than the pooler's backends each get their own rows, and nothing is lost; where the
pooler loses a prepare (26000 here, by deallocating behind psycopg's back), the search still answers, prepares go off
for the process, logged once, and the connection prepares nothing from then on. The corpus and the server are
`tests/test_pooled_search.py`'s."""

import logging
import os
import threading

import psycopg
import pytest
from psycopg.rows import dict_row

import receiptdb.ledger as ledger_mod
from receiptdb import pooling
from tests import isolation
from tests.helpers import DIRECT_DSN, DSN, WireRelay
from tests.test_pooled_search import (  # noqa: F401 (corpus: a fixture)
    DEFAULT, EMB, TENANT, _payloads, _request, _switch, corpus, served)

pytestmark = pytest.mark.usefixtures("corpus")


@pytest.fixture
def prepared(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_POOLER_PREPARED", "on")
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)  # the "index" variant's: the index scan, not the exact one
    _switch(monkeypatch, True)  # RECEIPTDB_SEARCH_FEWER_MESSAGES and RECEIPTDB_SEARCH_GENERIC_PLAN on
    pooling._prepares_off.clear()
    yield
    pooling._prepares_off.clear()


def _generic_plans(app) -> int:
    """Generic plans the pool's connection ran for the indexed search's statement (its `halfvec` index expression)."""
    with app.state.pool.connection() as conn:
        return conn.execute("SELECT coalesce(sum(generic_plans), 0)::int AS n FROM pg_prepared_statements "
                            "WHERE statement LIKE '%%halfvec(256)%%'", prepare=False).fetchone()["n"]


def test_a_pooled_search_is_prepared_under_a_generic_plan(prepared, monkeypatch):
    """On, a warm pooled indexed search reuses one prepared statement's generic plan, still in one round trip."""
    relay = WireRelay(DSN)
    try:
        with served(monkeypatch, relay.dsn()) as api:
            first = _request(api, "index")
            for _ in range(3):
                assert _request(api, "index") == first
            monkeypatch.setattr(ledger_mod, "_SEARCH_CFG_TTL", 3600.0)  # no settings re-read inside the count (1 s TTL: +1)
            assert relay.measure(lambda: _request(api, "index")) == 1
            assert _generic_plans(api.app) >= 3
    finally:
        relay.close()
    assert not pooling.prepares_off()


def test_off_nothing_is_prepared(monkeypatch):
    """The default: behind RECEIPTDB_POOLER=transaction psycopg prepares nothing (a pooler may route the EXECUTE to a
    backend that never saw the PREPARE)."""
    monkeypatch.setenv("RECEIPTDB_POOLER_PREPARED", "off")
    _switch(monkeypatch, True)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    with served(monkeypatch, DSN) as api:
        for _ in range(4):
            _request(api, "index")
        assert _generic_plans(api.app) == 0


def test_a_lost_prepare_turns_prepares_off_and_the_search_answers(prepared, monkeypatch, caplog):
    """The pooler loses a prepared statement (deallocated behind psycopg's back, as a pooler that doesn't track them
    would route the EXECUTE elsewhere): the search answers the same, unprepared, prepares go off for the process with
    one warning, and the connection prepares nothing after."""
    with served(monkeypatch, DSN) as api:
        first = _request(api, "index")  # cold: the search's settings are read first
        assert _request(api, "index") == first  # warm: prepared
        assert _generic_plans(api.app) >= 1
        with api.app.state.pool.connection() as conn:
            conn.pgconn.exec_(b"DEALLOCATE ALL")
        with caplog.at_level(logging.WARNING, logger="receiptdb.pooling"):
            assert _request(api, "index") == first
            assert _request(api, "index") == first
        assert pooling.prepares_off()
        assert sum("lost a prepared statement" in r.getMessage() for r in caplog.records) == 1
        assert _generic_plans(api.app) == 0
        with api.app.state.pool.connection() as conn:
            assert conn.prepare_threshold is None


@pytest.mark.parametrize("threshold", [None, 5], ids=["as shipped", "control: psycopg's own threshold"])
def test_only_a_statement_that_asks_is_prepared(prepared, monkeypatch, threshold):
    """On, the pool's connections prepare only what asks (`pooling.PREPARE_ON_REQUEST`): eight writes, each statement
    of theirs run past psycopg's threshold of five, leave nothing prepared on the connection or its backend, and the
    indexed search after them is still prepared. PgBouncer sends each named statement's Bind to the backend in a
    write of its own, which capped writes through it 4 to 5% lower when a write prepared three (2026-12-01). The
    control runs the same requests under psycopg's default rule: the writes' statements are ones it would prepare."""
    if threshold is not None:
        monkeypatch.setattr(pooling, "PREPARE_ON_REQUEST", threshold)

    def prepared_statements(api) -> list[str]:
        with api.app.state.pool.connection() as conn:
            assert conn.prepare_threshold == pooling.PREPARE_ON_REQUEST
            assert len(conn._prepared._names) == conn.execute(
                "SELECT count(*) AS n FROM pg_prepared_statements", prepare=False).fetchone()["n"]
            return [r["statement"] for r in conn.execute("SELECT statement FROM pg_prepared_statements", prepare=False)]

    with served(monkeypatch, DSN) as api:  # one pool connection on one backend: what it prepared is all there is
        for i in range(8):
            r = api.post("/v1/sources", headers={"Authorization": "Bearer k"},
                         json={"uri": f"doc://on-request/{threshold}/{i}", "text": f"note {i}",
                               "labels": {"trust": "verified", "license": "internal"}})
            assert r.status_code == 200, r.text[:300]
        after_writes = prepared_statements(api)
        if threshold is None:
            assert after_writes == []
        else:
            assert any("INSERT INTO records" in s for s in after_writes), after_writes
        for _ in range(2):
            _request(api, "index")
        searches = [s for s in prepared_statements(api) if "halfvec(256)" in s]
        assert len(searches) == 1
    assert not pooling.prepares_off()


def test_through_a_pgbouncer_that_tracks_prepares_tenants_never_meet(prepared, monkeypatch):
    """Through PgBouncer in transaction mode with max_prepared_statements set (our compose files and CI's), eight pool
    connections over its four backends: tenants' and the pool's own searches, concurrently, prepared, each get their
    own rows only, nothing is lost (prepares stay on), and each is one round trip."""
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    from tests.test_pooling import same_database
    same_database(pooled, DIRECT_DSN)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(pooling, "POOL_CHECK_IDLE", 3600.0)
    errors = []
    relay = WireRelay(pooled)
    try:
        with served(monkeypatch, relay.dsn(), pool_size=8) as api:
            def worker(variant, prefix):
                for _ in range(15):
                    try:
                        payloads = _payloads(variant, _request(api, variant))
                    except AssertionError as e:
                        errors.append(str(e)[:200])
                        continue
                    if not payloads or not all(p.startswith(prefix) for p in payloads):
                        errors.append((variant, payloads[:2]))
            threads = [threading.Thread(target=worker, args=a) for a in
                       [("index", "T a "), ("the pool's own schema", "D a "), ("hybrid", "T a "), ("memory", "Alice "),
                        ("index", "T a "), ("the pool's own schema", "D a ")]]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert not errors, errors[:5]
            assert not pooling.prepares_off(), "PgBouncer lost a prepare: is max_prepared_statements set?"
            monkeypatch.setattr(ledger_mod, "_SEARCH_CFG_TTL", 3600.0)  # no settings re-read inside the count (1 s TTL: +1)
            assert relay.measure(lambda: _request(api, "index")) == 1
    finally:
        relay.close()
    seen = 0  # PgBouncer's own names on its backends: the searches were prepared through it, not silently unprepared
    for _ in range(8):
        with psycopg.connect(pooled, autocommit=True, prepare_threshold=None) as conn:
            seen += conn.execute("SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'PGBOUNCER_%'").fetchone()[0]
    assert seen > 0
    with psycopg.connect(pooled, autocommit=True, prepare_threshold=None) as conn:
        assert conn.execute("SELECT current_setting('transaction_read_only')").fetchone()[0] == "off"


def _armable(threshold: int = 1):
    """A connection as the server's pool makes one with RECEIPTDB_POOLER_PREPARED=on: the guard, prepares from the
    `threshold`th run, its statement names from a random offset."""
    conn = psycopg.connect(DSN, autocommit=True, prepare_threshold=threshold, row_factory=dict_row,
                           cursor_factory=pooling.pool_cursor_class(False))
    pooling.install_guard(conn)
    pooling.unique_names(conn)
    conn.execute(f'SET search_path TO "{isolation.scoped(DEFAULT)}", public', prepare=False)
    return conn


def test_each_connection_names_its_statements_apart(prepared):
    """psycopg names a connection's statements from `_pg3_0`; two pool connections' would be the same names for
    different statements, which a pooler that doesn't rename them could run for the wrong client with no error. The
    pool starts each at a random offset (psycopg's private `_prepared_idx`, pinned here by the name Postgres holds)."""
    a, b = _armable(), _armable()
    try:
        idx = a._prepared._prepared_idx
        assert idx > 0 and idx != b._prepared._prepared_idx
        a.execute("SELECT 1 AS one", prepare=True)
        names = [r["name"] for r in a.execute("SELECT name FROM pg_prepared_statements", prepare=False)]
        assert names == [f"_pg3_{idx}"]
    finally:
        a.close()
        b.close()


def test_an_armed_statement_whose_prepare_is_lost_is_sent_again(prepared):
    """The guard's own retry: a statement prepared on an armed connection, deallocated behind psycopg's back (26000),
    answers the same, unprepared, in the request's schema; prepares go off."""
    conn = _armable()
    tenant = isolation.scoped(TENANT)
    try:
        with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
            for _ in range(3):  # prepared from the second
                assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
            conn.pgconn.exec_(b"DEALLOCATE ALL")
            assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
        assert pooling.prepares_off() and conn.prepare_threshold is None
    finally:
        conn.close()


def test_an_armed_statement_whose_plan_went_stale_is_sent_again(prepared, caplog):
    """GK-1 on the guard's path: a statement prepared on an armed connection reads `*` from a table a migration then
    extends (0A000, "cached plan must not change result type"): the connection's prepared statements are dropped and
    the statement answers at the new shape, sent again once, in the request's schema; prepares stay on."""
    conn = _armable()
    tenant = isolation.scoped(TENANT)
    with psycopg.connect(DIRECT_DSN, autocommit=True) as other:
        other.execute(f'CREATE TABLE "{tenant}".gk1_probe (a int)')
        other.execute(f'INSERT INTO "{tenant}".gk1_probe VALUES (1)')
        try:
            with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
                for _ in range(3):
                    assert conn.execute("SELECT * FROM gk1_probe", prepare=True).fetchall() == [{"a": 1}]
                other.execute(f'ALTER TABLE "{tenant}".gk1_probe ADD COLUMN b text')
                with caplog.at_level(logging.WARNING, logger="receiptdb.pooling"):
                    assert conn.execute("SELECT * FROM gk1_probe", prepare=True).fetchall() == [{"a": 1, "b": None}]
                assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
            assert not pooling.prepares_off() and conn.prepare_threshold is not None
            assert [r.getMessage() for r in caplog.records if "result type changed" in r.getMessage()]
        finally:
            conn.close()
            other.execute(f'DROP TABLE "{tenant}".gk1_probe')


def test_a_duplicate_name_on_the_backend_is_caught_as_well(prepared):
    """42P05: the name psycopg prepares next already exists on the backend (another client's, through a pooler that
    doesn't rename them): the statement answers, unprepared; prepares go off."""
    conn = _armable()
    tenant = isolation.scoped(TENANT)
    try:
        with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
            name = f"_pg3_{conn._prepared._prepared_idx}".encode()
            assert conn.pgconn.prepare(name, b"SELECT 42").status == psycopg.pq.ExecStatus.COMMAND_OK
            assert conn.execute("SELECT current_schema() AS s", prepare=True).fetchone()["s"] == tenant
        assert pooling.prepares_off() and conn.prepare_threshold is None
    finally:
        conn.close()


def test_a_lost_prepare_outside_a_search_fails_once_and_turns_prepares_off(prepared):
    """Any other route's statement (unarmed, in its request's transaction): it fails, and prepares go off, so the next
    request on any connection doesn't."""
    conn = _armable()
    try:
        for _ in range(2):
            with conn.transaction():
                conn.execute("SELECT count(*) AS n FROM records")
        conn.pgconn.exec_(b"DEALLOCATE ALL")
        with pytest.raises(psycopg.errors.InvalidSqlStatementName), conn.transaction():
            conn.execute("SELECT count(*) AS n FROM records")
        assert pooling.prepares_off() and conn.prepare_threshold is None
        with conn.transaction():
            assert conn.execute("SELECT count(*) AS n FROM records").fetchone()["n"] > 0
    finally:
        conn.close()


def test_a_lost_prepare_inside_a_transaction_fails_and_turns_prepares_off(prepared):
    """A statement on an armed connection inside the caller's transaction, its prepare lost: not sent again (the error
    aborted the transaction), so it fails, but prepares go off all the same, so the connection fails that way once at
    most (the lost prepare is tested before the nesting is)."""
    conn = _armable()
    tenant = isolation.scoped(TENANT)
    try:
        with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
            for _ in range(3):  # prepared from the second, outside a transaction
                assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
            conn.pgconn.exec_(b"DEALLOCATE ALL")
            with pytest.raises(psycopg.errors.InvalidSqlStatementName), conn.transaction():
                conn.execute("SELECT current_schema() AS s")
            assert pooling.prepares_off() and conn.prepare_threshold is None
            with conn.transaction():
                assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
    finally:
        conn.close()


def test_a_write_on_a_search_route_is_still_refused_with_prepares_on(prepared, monkeypatch):
    """With the switch on, a write on a search route's connection still fails with 25006 and writes nothing, raised as
    `WriteOnSearchConnection`: a 500, not a read-only database's 503 with Retry-After; prepares stay on (a 25006 is not
    a lost prepare)."""
    refused = []
    search = ledger_mod.Ledger.search_vector

    def writing(self, *a, **kw):
        try:
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('m634b-planted', 'x')")
        except psycopg.errors.ReadOnlySqlTransaction as e:
            refused.append(e.sqlstate)
            raise
        return search(self, *a, **kw)
    monkeypatch.setattr(ledger_mod.Ledger, "search_vector", writing)
    with served(monkeypatch, DSN, raise_server_exceptions=False) as api:
        r = api.post("/v1/search", json={"vector": EMB.embed("x"), "model": EMB.model, "k": 5},
                     headers={"Authorization": "Bearer t"})
        assert r.status_code == 500 and "Retry-After" not in r.headers, (r.status_code, r.headers)
    assert refused == ["25006"]
    assert not pooling.prepares_off()
    with psycopg.connect(DIRECT_DSN) as conn:
        assert conn.execute(f'SELECT count(*) FROM "{isolation.scoped(TENANT)}".settings WHERE key = %s',
                            ("m634b-planted",)).fetchone()[0] == 0


def test_a_write_on_the_retry_after_a_lost_prepare_is_marked(prepared):
    """The guard's retry (prepare lost, sent again unprepared) runs under the same mark: a 25006 there is this armed
    connection's, `WriteOnSearchConnection` (the 500), not a read-only database's 503. The statement writes only once
    a session setting says so, which is set between its prepared runs and the retry."""
    conn = _armable()
    tenant = isolation.scoped(TENANT)
    seq = f'"{tenant}".m634b_retry_write'
    statement = (f"SELECT CASE WHEN current_setting('receiptdb_test.write', true) = 'on' "
                 f"THEN nextval('{seq}') END AS n")
    with psycopg.connect(DIRECT_DSN, autocommit=True) as admin:
        admin.execute(f"DROP SEQUENCE IF EXISTS {seq}")
        admin.execute(f"CREATE SEQUENCE {seq}")
    try:
        with pytest.raises(pooling.WriteOnSearchConnection):
            with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
                for _ in range(3):  # prepared from the second; writes nothing
                    assert conn.execute(statement).fetchone()["n"] is None
                conn.pgconn.exec_(b"DEALLOCATE ALL")
                conn.pgconn.exec_(b"SET receiptdb_test.write = on")
                conn.execute(statement)  # 26000, then the retry: nextval in a read-only transaction, 25006
        assert pooling.prepares_off() and conn.prepare_threshold is None
        with psycopg.connect(DIRECT_DSN, autocommit=True) as admin:
            assert admin.execute(f"SELECT is_called FROM {seq}").fetchone()[0] is False
    finally:
        conn.close()
        with psycopg.connect(DIRECT_DSN, autocommit=True) as admin:
            admin.execute(f"DROP SEQUENCE IF EXISTS {seq}")


def test_the_pool_turns_prepares_off_on_connections_idle_when_it_tripped(prepared):
    """The connections idle in the pool when prepares went off get none from their next checkout, before any
    statement; new ones from their opening."""
    pool = pooling.ReconnectingPool(DSN, min_size=2, max_size=3, kwargs={"autocommit": True, "prepare_threshold": 5},
                                    open=True, unique_names=True)
    try:
        pool.wait(timeout=10)
        conns = [pool.getconn(), pool.getconn()]
        assert all(c.prepare_threshold == 5 for c in conns)
        assert len({c._prepared._prepared_idx for c in conns}) == 2  # names apart
        for c in conns:
            pool.putconn(c)
        pooling._prepares_off.set()
        conns = [pool.getconn(), pool.getconn(), pool.getconn()]  # the two idle, and a new one
        assert all(c.prepare_threshold is None for c in conns)
        for c in conns:
            pool.putconn(c)
    finally:
        pool.close()
