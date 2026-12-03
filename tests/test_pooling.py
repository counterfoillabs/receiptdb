"""Connection poolers (audit F-5; roadmap M1-01, ADR-0002): the session-state guard, and the server's
transaction mode, through a real PgBouncer when RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN names one (`make up`)."""

import psycopg
import pytest

from receiptdb import ReceiptError
from receiptdb.ledger import check_session_pooling
from tests.helpers import DIRECT_DSN, DSN


def connect():
    try:
        return psycopg.connect(DSN, autocommit=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def test_a_direct_connection_passes():
    connect().close()
    check_session_pooling(DSN)


def test_a_pooler_that_hands_one_clients_session_to_another_is_refused():
    shared = connect()  # what a transaction pooler does: B gets the server connection A just released
    with pytest.raises(ReceiptError, match="transaction-mode pooler"):
        check_session_pooling(connect=lambda: shared)
    shared.close()


def test_a_pooler_that_moves_a_client_between_backends_is_refused():
    first, other, b = connect(), connect(), connect()

    class Moving:  # A's first statement runs on one backend, its next on another
        def __init__(self):
            self.backends = [first, other]

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def execute(self, *args):
            return self.backends.pop(0).execute(*args)

    conns = iter([Moving(), b])
    with pytest.raises(ReceiptError, match="transaction-mode pooler"):
        check_session_pooling(connect=lambda: next(conns))
    for c in (first, other, b):
        c.close()


@pytest.mark.parametrize("env, refused", [("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN", True),
                                          ("RECEIPTDB_TEST_PGBOUNCER_SESSION_DSN", False)])
def test_real_pgbouncer(env, refused):
    """Run with PgBouncer in front of the test database, e.g. edoburu/pgbouncer with POOL_MODE set."""
    import os
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{env} not set")
    for _ in range(5):
        if refused:
            with pytest.raises(ReceiptError, match="transaction-mode pooler"):
                check_session_pooling(dsn)
        else:
            check_session_pooling(dsn)


def test_ledger_connect_runs_the_guard_once_per_dsn(monkeypatch):
    """Issue hunt H-003: the CLI, the MCP server and the integrations connect through Ledger.connect."""
    import receiptdb.ledger as ledger_mod
    from receiptdb import Ledger
    calls = []
    monkeypatch.setattr(ledger_mod, "check_session_pooling", lambda dsn=None, **kw: calls.append(dsn))
    monkeypatch.setattr(ledger_mod, "_SESSION_CHECKED", set())
    for _ in range(3):
        Ledger.connect(schema="receipt_test_pooling_guard").close()
    assert len(calls) == 1

    def refuse(dsn=None, **kw):
        raise ReceiptError("the RECEIPTDB_DSN connection goes through a transaction-mode pooler")
    monkeypatch.setattr(ledger_mod, "check_session_pooling", refuse)
    monkeypatch.setattr(ledger_mod, "_SESSION_CHECKED", set())
    with pytest.raises(ReceiptError, match="transaction-mode pooler"):
        Ledger.connect(schema="receipt_test_pooling_guard")


def test_transaction_mode_needs_a_direct_dsn(monkeypatch):
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    connect().close()
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.delenv("RECEIPTDB_DIRECT_DSN", raising=False)
    with pytest.raises(ReceiptError, match="RECEIPTDB_DIRECT_DSN"):
        with TestClient(create_app(schema="receipt_test_pooling_mode", api_key="k")):
            pass
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DSN)
    with TestClient(create_app(schema="receipt_test_pooling_mode", api_key="k")) as api:
        assert api.get("/ready").status_code == 200


def test_scoped_sets_the_schema_per_transaction_or_per_session():
    from receiptdb import pooling
    conn = connect()
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS receipt_test_pooling_scoped")
        conn.execute("SET search_path TO public")
        with pooling.scoped(conn, "receipt_test_pooling_scoped", transaction=True):
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
            assert conn.execute("SELECT current_schema()").fetchone()[0] == "receipt_test_pooling_scoped"
        assert conn.execute("SELECT current_schema()").fetchone()[0] == "public"  # LOCAL: gone with the transaction
        with pooling.scoped(conn, "receipt_test_pooling_scoped", transaction=False, default="public"):
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
            assert conn.execute("SELECT current_schema()").fetchone()[0] == "receipt_test_pooling_scoped"
        assert conn.execute("SELECT current_schema()").fetchone()[0] == "public"  # restored
    finally:
        conn.execute("DROP SCHEMA receipt_test_pooling_scoped CASCADE")
        conn.close()


def same_database(pooled: str, direct: str) -> None:
    """Fails, naming both, unless `direct` reaches the cluster and database the PgBouncer at `pooled` fronts."""
    query = "SELECT (SELECT system_identifier FROM pg_control_system())::text AS id, current_database() AS db"
    found = []
    for dsn in (pooled, direct):
        with psycopg.connect(dsn, autocommit=True, prepare_threshold=None) as conn:
            found.append(conn.execute(query).fetchone())
    assert found[0] == found[1], (f"RECEIPTDB_DIRECT_DSN (or RECEIPTDB_DSN) isn't the database behind "
                                  f"RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN: {found[1]} against {found[0]}")


def test_the_server_serves_through_a_transaction_pooler(monkeypatch):
    """M1-01 end to end on the Community server: writes, searches, retraction and the feed through PgBouncer in
    transaction mode, with a pool larger than the pooler's so requests share and switch backends."""
    import os
    import threading

    from fastapi.testclient import TestClient

    from receiptdb import HashEmbedder
    from receiptdb.server import create_app
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    emb = HashEmbedder()
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    # The direct connection must reach the database behind the pooler (FK-3): the suite's direct DSN, checked to be
    # the pooler's backend, never the registry's default (that is the developer's own database whenever the suite
    # runs elsewhere)
    same_database(pooled, DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "8")
    L = {"trust": "verified", "license": "internal"}
    errors = []
    with TestClient(create_app(dsn=pooled, schema="receipt_test_pooling_server", api_key="k", embedder=emb)) as api:
        api.headers["Authorization"] = "Bearer k"
        assert api.get("/ready").status_code == 200

        def worker(w):
            for i in range(8):
                uri = f"doc://w{w}/{i}"
                src = api.post("/v1/sources", json={"uri": uri, "text": f"worker {w} note {i}", "labels": L})
                if src.status_code != 200:
                    errors.append(("source", src.status_code, src.text[:200])); continue
                ids = api.post("/v1/records/batch", json={"items": [{"kind": "chunk", "payload": f"worker {w} note {i}",
                               "inputs": [src.json()["id"]], "transform": "t@1"}]}).json()["ids"]
                api.post("/v1/embeddings", json={"model": emb.model, "items": [{"record_id": ids[0], "vector": emb.embed(f"worker {w} note {i}")}]})
                r = api.post("/v1/search", json={"vector": emb.embed(f"worker {w} note"), "model": emb.model, "k": 3,
                                                 "query": f"worker {w} note", "mode": "hybrid"})
                if r.status_code != 200 or not r.json()["hits"]:
                    errors.append(("search", r.status_code, r.text[:200]))
                if i % 3 == 2:
                    r = api.post("/v1/retract", json={"uri": uri, "reason": "t"})
                    if r.status_code != 200:
                        errors.append(("retract", r.status_code, r.text[:200]))
                    if api.get(f"/v1/records/{ids[0]}").json()["status"] != "retracted":  # read your own writes
                        errors.append(("read-your-writes", uri))
        threads = [threading.Thread(target=worker, args=(w,)) for w in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, errors[:5]
        feed = api.get("/v1/events", params={"limit": 500}).json()
        assert any(e["op"] == "retract" for e in feed["events"])
        assert api.get("/v1/status").json()["schema_version"] >= 3


def test_the_library_prefers_the_direct_dsn(monkeypatch):
    """Next to a server behind a transaction pooler, the CLI, the Helm jobs and the integrations connect
    through RECEIPTDB_DIRECT_DSN when it's set, and through RECEIPTDB_DSN otherwise."""
    from receiptdb import Ledger
    connect().close()
    monkeypatch.setenv("RECEIPTDB_DSN", DSN + "?application_name=pooled")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DSN + "?application_name=direct")
    led = Ledger.connect(schema="receipt_test_pooling_direct")
    assert led.conn.execute("SHOW application_name").fetchone()["application_name"] == "direct"
    led.close()
    monkeypatch.delenv("RECEIPTDB_DIRECT_DSN")
    led = Ledger.connect(schema="receipt_test_pooling_direct")
    assert led.conn.execute("SHOW application_name").fetchone()["application_name"] == "pooled"
    led.close()


def test_connections_probe_an_idle_peer_and_a_dsn_keeps_its_own():
    """Review AY-9: the connections behind session advisory locks ask the server to probe an idle client (a lost host's
    locks go within two minutes, not the OS's two hours), and libpq to probe the server, unless the DSN says otherwise."""
    from receiptdb import pooling
    connect().close()
    conn = pooling.connect(DSN, autocommit=True)
    try:
        server = {n: int(conn.execute(f"SHOW tcp_keepalives_{n}").fetchone()[0]) for n, _ in pooling.KEEPALIVES}
        assert all(1 <= server[n] <= v for n, v in pooling.KEEPALIVES) or conn.info.host.startswith("/")  # a socket has none
        assert conn.info.get_parameters()["keepalives_idle"] == "60"
    finally:
        conn.close()
    conn = pooling.connect(DSN + ("&" if "?" in DSN else "?") + "keepalives_idle=30", autocommit=True)
    try:
        assert conn.info.get_parameters()["keepalives_idle"] == "30"
    finally:
        conn.close()


@pytest.mark.parametrize("version, warned", [("1.24.1", False), ("1.25.0", False), ("2.0", False), ("1.24.0", True),
                                             ("1.21.0", True), ("1.17", True), (None, False), ("unknown", False)])
def test_a_pgbouncer_older_than_the_tested_one_is_warned_about(version, warned):
    """FZ-15: searches behind a transaction pooler are pipelined, and only CI's PgBouncer is tested; an older one is
    named with the way back (both search switches off), a newer one or an unreadable version is not warned about."""
    from receiptdb import pooling
    warning = pooling.pooler_warning(version)
    assert bool(warning) == warned
    if warned:
        assert f"PgBouncer {version} is older than 1.24.1" in warning
        assert "RECEIPTDB_SEARCH_IMPLICIT=off and RECEIPTDB_SEARCH_FEWER_MESSAGES=off" in warning


def test_the_pooler_version_is_read_from_pgbouncers_console_or_said_unreadable(monkeypatch):
    """FZ-15: `SHOW VERSION` on PgBouncer's console, the only place it reports its version; a console that refuses the
    role (CI's PgBouncer has no stats_users), or a pooler that isn't PgBouncer, is (None, why), never an error."""
    import os

    from receiptdb import pooling
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    version, why = pooling.pooler_version(pooled)
    assert (version is None) == (why is not None)
    if version is not None:
        assert version[0].isdigit()
    version, why = pooling.pooler_version(DSN)  # Postgres itself: no `pgbouncer` database
    assert version is None and why

    class Console:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def execute(self, statement):
            assert statement == "SHOW VERSION"
            return self

        def fetchone(self):
            return ("PgBouncer 1.21.0",)
    seen = []
    monkeypatch.setattr(psycopg, "connect", lambda conninfo, **kw: seen.append(conninfo) or Console())
    assert pooling.pooler_version("postgresql://u:p@pooler:6432/receipt") == ("1.21.0", None)
    assert "dbname=pgbouncer" in seen[0] and "target_session_attrs=any" in seen[0]
