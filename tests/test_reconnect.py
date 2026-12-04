"""A database outage of seconds, then back (M5-50): the server's pool reconnects within about a second of the database
answering again, not after psycopg_pool's own backoff (1 s doubling to minutes). The database goes away behind a TCP
proxy the test closes and reopens: its connections are cut and new ones refused, as in a failover or a restart."""

import logging
import socket
import threading
import time

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo
import pytest

from receiptdb import Ledger
from tests.helpers import DIRECT_DSN, DSN

SCHEMA = "receipt_test_reconnect"


class Proxy:
    """A TCP proxy to Postgres on a port of its own: `down()` cuts every connection and refuses new ones (the port
    closed), `up()` listens on the same port again."""

    def __init__(self, host: str, port: int):
        self.target = (host, port)
        self.port = 0
        self._lock = threading.Lock()
        self._socks: list[socket.socket] = []
        self._listener: socket.socket | None = None
        self.stalled = False  # `stall()`: every byte held, in both directions, until `unstall()`
        self.up()

    def stall(self) -> None:
        """Connections stay open and new ones are taken, but nothing is answered: PgBouncer up with its PostgreSQL
        down, which holds a statement for its query_wait_timeout (120 s) and drops a cancel."""
        self.stalled = True

    def unstall(self) -> None:
        self.stalled = False

    def up(self) -> None:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", self.port))
        s.listen(64)
        s.settimeout(0.05)
        self.port = s.getsockname()[1]
        self._listener = s
        threading.Thread(target=self._accept, args=(s,), daemon=True, name="proxy-accept").start()

    def down(self) -> None:
        listener, self._listener = self._listener, None
        if listener is not None:
            listener.close()
        with self._lock:
            socks, self._socks = self._socks, []
        for s in socks:
            for step in (lambda: s.shutdown(socket.SHUT_RDWR), s.close):
                try:
                    step()
                except OSError:
                    pass

    def _accept(self, listener: socket.socket) -> None:
        while self._listener is listener:
            try:
                client, _ = listener.accept()
            except (TimeoutError, socket.timeout):
                continue
            except OSError:
                return
            try:
                server = socket.create_connection(self.target, timeout=5)
            except OSError:
                client.close()
                continue
            client.settimeout(None)
            server.settimeout(None)
            with self._lock:
                self._socks += [client, server]
            for a, b in ((client, server), (server, client)):
                threading.Thread(target=self._pump, args=(a, b), daemon=True, name="proxy-pump").start()

    def _pump(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while data := src.recv(65536):
                while self.stalled:
                    time.sleep(0.01)
                dst.sendall(data)
        except OSError:
            pass
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def dsn(self, dsn: str) -> str:
        return make_conninfo(dsn, host="127.0.0.1", port=str(self.port))

    @classmethod
    def to(cls, dsn: str) -> "Proxy":
        params = conninfo_to_dict(dsn)
        return cls(params.get("host") or "localhost", int(params.get("port") or 5432))


@pytest.fixture
def proxy():
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    p = Proxy.to(DSN)
    yield p
    p.down()


@pytest.fixture
def api(proxy, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "4")
    monkeypatch.setenv("RECEIPTDB_POOL_TIMEOUT", "2")
    app = create_app(dsn=proxy.dsn(DSN), schema=SCHEMA, api_key="k")
    with TestClient(app) as c:
        c.headers["Authorization"] = "Bearer k"
        yield c, app


def _outage(c, app, proxy, seconds: float, traffic: bool, probe: str = "/v1/status") -> float:
    """Take the database away for `seconds` (requests keep arriving when `traffic`), bring it back, and return how long
    after that the first request to `probe` succeeded. The pool is warmed to its full size first, so an idle outage
    leaves every pooled connection dead."""
    held = [app.state.pool.getconn(timeout=10) for _ in range(app.state.pool.max_size)]
    for conn in held:
        app.state.pool.putconn(conn)
    assert c.get("/v1/status").status_code == 200
    proxy.down()
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if traffic:
            assert c.get("/v1/status").status_code == 503
        time.sleep(0.2)
    proxy.up()
    back = time.monotonic()
    while c.get(probe).status_code != 200:
        assert time.monotonic() - back < 60, "the server never served again"
    return time.monotonic() - back


@pytest.mark.timing
@pytest.mark.parametrize("traffic", [True, False], ids=["requests-during-the-outage", "idle-during-the-outage"])
def test_the_server_serves_within_seconds_of_the_database_coming_back(api, proxy, traffic):
    """10 s down: psycopg_pool's own backoff (1, 2, 4, 8 s) had the next attempt seconds after the database was back
    (M5-50's before); ours tries about a second apart, so the first request succeeds within about a second of it."""
    c, app = api
    took = _outage(c, app, proxy, 10, traffic)
    assert took < 2.5, f"the first request succeeded {took:.1f} s after the database was back"


@pytest.mark.timing
def test_ready_comes_back_with_the_database_however_many_idle_connections_died(api, proxy):
    """FW-1's review: a checkout waited between dead pooled connections (0.1, 0.2, 0.4 s...), so recovery grew with the
    pool and /ready (a 2 s checkout) stayed unready 10 to 14 s at pool 10. Dead ones are now tried at once."""
    c, app = api
    took = _outage(c, app, proxy, 5, False, probe="/ready")
    assert took < 2.5, f"/ready answered 200 {took:.1f} s after the database was back"


def test_the_backoff_is_short_and_capped():
    """The delays the pool waits between connection attempts: 0.1 s doubling to the 1 s ceiling, each within 10%, and
    never past the give-up time, jitter included."""
    from receiptdb.pooling import ReconnectBackoff
    attempt, now, delays = ReconnectBackoff(timeout=300), 0.0, []
    for _ in range(10):
        attempt.update_delay(now)
        delays.append(attempt.delay)
        now += attempt.delay
    for got, want in zip(delays, [0.1, 0.2, 0.4, 0.8] + [1.0] * 6):
        assert want * 0.9 <= got <= want * 1.1, delays
    for left in (0.5, 0.99, 0.0):
        attempt.update_delay(attempt.give_up_at - left)
        assert attempt.delay <= left + 1e-9


def test_a_slot_given_up_logs_and_is_regrown(proxy, caplog):
    """After `reconnect_timeout` of failed attempts psycopg_pool gives a slot up, silently; ours says so at WARNING and
    opens a new slot when the pool is below its minimum, so it serves again as soon as the database does. One slot in
    all (min and max 1): without the reopening the pool would have none."""
    from receiptdb.pooling import ReconnectingPool
    proxy.down()
    pool = ReconnectingPool(proxy.dsn(DSN), min_size=1, max_size=1, timeout=1, reconnect_timeout=0.5, open=True)
    try:
        with caplog.at_level(logging.WARNING, logger="receiptdb.pooling"):
            deadline = time.monotonic() + 10
            while not any("gave up" in r.getMessage() for r in caplog.records):
                assert time.monotonic() < deadline, "no warning"
                time.sleep(0.05)
        assert pool.get_stats()["pool_size"] == 1  # the slot is open again, trying
        proxy.up()
        t = time.monotonic()
        with pool.connection(timeout=5) as conn:
            assert conn.execute("SELECT 1").fetchone()[0] == 1
        assert time.monotonic() - t < 2.5
    finally:
        pool.close()


def test_connection_errors_are_logged_once_a_minute(monkeypatch):
    """psycopg_pool logs every failed attempt (about one a second per slot with our backoff): the first passes, then one
    a minute with the count held back, and the first after a connection succeeds passes again."""
    from receiptdb import pooling
    throttle = pooling.ConnectErrorThrottle()
    clock = [100.0]
    monkeypatch.setattr(pooling, "_monotonic", lambda: clock[0])

    def record(msg="error connecting in %r: %s"):
        return logging.LogRecord("psycopg.pool", logging.WARNING, __file__, 1, msg, ("pool-1", "refused"), None)
    passed = []
    for _ in range(120):  # 10 a second for 12 s, then 60 s on
        r = record()
        passed.append(throttle.filter(r) and r.getMessage())
        clock[0] += 0.1
    assert sum(1 for p in passed if p) == 1
    clock[0] += 60
    r = record()
    assert throttle.filter(r) and "(and 119 more like it in the last 72 s)" in r.getMessage()
    assert throttle.filter(record("discarding broken connection: %s %s"))  # others untouched
    throttle.connected()
    assert throttle.filter(record())  # a new outage's first line passes


def test_a_connection_attempt_is_bounded_and_reaches_a_primary_unless_the_dsn_says_otherwise():
    """M5-10: the pools' connections time out after CONNECT_TIMEOUT and refuse a standby (target_session_attrs), unless
    the DSN sets either; a multi-host DSN keeps its hosts."""
    from receiptdb.pooling import CONNECT_TIMEOUT, with_connect_defaults
    got = conninfo_to_dict(with_connect_defaults("postgresql://u:p@db:5432/x"))
    assert (got["connect_timeout"], got["target_session_attrs"], got["tcp_user_timeout"]) == (
        str(CONNECT_TIMEOUT), "read-write", "120000")
    # the pools' connections get the keepalives too (a host dead under an acknowledged statement: 2 min, not 2 h)
    assert (got["keepalives_idle"], got["keepalives_interval"], got["keepalives_count"]) == ("60", "10", "6")
    got = conninfo_to_dict(with_connect_defaults("host=db keepalives_idle=30 keepalives_interval=5 keepalives_count=3"))
    assert got["tcp_user_timeout"] == "45000"  # the span of the keepalives in effect, not the defaults' 2 min
    got = conninfo_to_dict(with_connect_defaults("host=db connect_timeout=20 target_session_attrs=any"))
    assert (got["connect_timeout"], got["target_session_attrs"]) == ("20", "any")
    got = conninfo_to_dict(with_connect_defaults("postgresql://u:p@a:5432,b:5433/x"))
    assert (got["host"], got["port"], got["target_session_attrs"]) == ("a,b", "5432,5433", "read-write")


def test_every_direct_connection_gets_the_defaults_and_a_keyword_wins(monkeypatch):
    """M5-10: `connect` (webhooks, the rebuild worker, the replica lock, migrations) bounds its attempt and reaches only a
    primary too: before, only the pools did, and a black-holed address cost the OS's two-minute TCP timeout."""
    from receiptdb import pooling
    seen = []

    class Stop(Exception):
        pass

    def fake(conninfo, **kw):
        seen.append({**conninfo_to_dict(conninfo), **{k: str(v) for k, v in kw.items()}})
        raise Stop
    monkeypatch.setattr(psycopg, "connect", fake)
    for kwargs in ({}, {"target_session_attrs": "any", "connect_timeout": 30}):
        with pytest.raises(Stop):
            pooling.connect("postgresql://u:p@db:5432/x", **kwargs)
    assert (seen[0]["connect_timeout"], seen[0]["target_session_attrs"]) == (str(pooling.CONNECT_TIMEOUT), "read-write")
    assert (seen[1]["connect_timeout"], seen[1]["target_session_attrs"]) == ("30", "any")
    with pytest.raises(Stop):
        pooling.connect("postgresql://u:p@db:5432/x?connect_timeout=9&target_session_attrs=any")
    assert (seen[2]["connect_timeout"], seen[2]["target_session_attrs"]) == ("9", "any")


def _read_only(dsn: str, attrs: str | None) -> str:
    """`dsn` on a session that is read-only from its start, as a standby's is: libpq sees
    `default_transaction_read_only` at startup, as it sees `in_hot_standby` on a standby (PostgreSQL 14+)."""
    extra = {"options": "-c default_transaction_read_only=on"}
    if attrs:
        extra["target_session_attrs"] = attrs
    return make_conninfo(dsn, **extra)


def test_a_standby_is_refused_by_default():
    """M5-10: a DSN that reaches a read-only server (a stale VIP on the old primary, now a standby) fails to connect, so
    the pool retries rather than serving from it."""
    from receiptdb import pooling
    with pytest.raises(psycopg.OperationalError, match="read-only|read-write"):
        pooling.connect(_read_only(DSN, None)).close()
    pooling.connect(_read_only(DSN, "any")).close()  # the support bundle's way in


def test_ready_and_writes_are_503_on_a_read_only_database(monkeypatch):
    """M5-10: a replica whose database takes no writes (a standby reached with target_session_attrs=any, or one that
    became read-only) is not ready, and a write there is a retryable 503, not a 500."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    Ledger.connect(DSN, schema=SCHEMA).close()  # the schema exists, migrated, before the session turns read-only
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "2")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)  # the schema setup at start writes: on the primary
    app = create_app(dsn=_read_only(DSN, "any"), schema=SCHEMA, api_key="k")
    with TestClient(app) as c:
        drains = []
        real = app.state.pool.drain
        app.state.pool.drain = lambda: (drains.append(1), real())
        r = c.post("/v1/sources", headers={"Authorization": "Bearer k"},
                   json={"uri": "ha://read-only", "text": "a write on a standby"})
        assert r.status_code == 503 and r.headers["Retry-After"] == "1" and "read-only" in r.json()["detail"], r.text
        r = c.get("/ready")
        assert r.status_code == 503 and "read-only" in r.json()["detail"], r.text
        assert drains == []  # a DSN that allows a standby would reconnect to the same one: draining only churns


def test_a_connection_gone_read_only_is_drained_and_ready_returns(monkeypatch):
    """M5-10: behind a pooler a client connection outlives a failover and can keep reaching the demoted node; once a
    pooled connection finds the database read-only, the pool's connections are replaced, and the replacements (which
    refuse a standby) serve again from the primary."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "1")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    app = create_app(dsn=DSN, schema=SCHEMA, api_key="k")
    with TestClient(app) as c:
        assert c.get("/ready").status_code == 200
        drains = []
        real = app.state.pool.drain
        app.state.pool.drain = lambda: (drains.append(1), real())
        with app.state.pool.connection() as conn:  # the pool's one connection now behaves as a demoted node's would
            conn.execute("SET SESSION default_transaction_read_only = on")
        r = c.get("/ready")
        assert r.status_code == 503 and "read-only" in r.json()["detail"], r.text
        assert drains == [1]
        deadline = time.monotonic() + 10
        while (r := c.get("/ready")).status_code != 200 and time.monotonic() < deadline:
            time.sleep(0.1)
        assert r.status_code == 200, r.text  # a fresh connection, read-write


# psycopg_pool 3.3.3's methods `ReconnectingPool` replaces, by the hash of their source: an upgrade that changes either
# fails here, to be re-read, rather than running a copy of the old logic or silently the long backoff (M5-50).
PINNED = {"_add_connection": "3dea89434146e65d84d74163945513cdd5270a15343ae78f61dff972f5279296",
          "_getconn_with_check_loop": "b9ad111ba759998c2b9e9f4e864e654e49a492da1a67d0fd9fc989640ee79add"}


def test_psycopg_pool_still_has_what_the_backoff_overrides():
    import hashlib
    import inspect

    from psycopg_pool import ConnectionPool
    from psycopg_pool.base import AttemptWithBackoff
    for name, digest in PINNED.items():
        assert hashlib.sha256(inspect.getsource(getattr(ConnectionPool, name)).encode()).hexdigest() == digest, name
    assert list(inspect.signature(ConnectionPool._add_connection).parameters) == ["self", "attempt", "growing"]
    assert list(inspect.signature(ConnectionPool._getconn_with_check_loop).parameters) == ["self", "deadline"]
    assert list(inspect.signature(ConnectionPool._connect).parameters) == ["self", "timeout"]
    assert list(inspect.signature(ConnectionPool._resolve_conninfo).parameters) == ["self"]
    assert {"_lock", "_nconns", "_pool", "run_task"} <= set(dir(ConnectionPool(open=False)))
    assert {"INITIAL_DELAY", "DELAY_JITTER", "DELAY_BACKOFF", "update_delay", "time_to_give_up"} <= set(dir(AttemptWithBackoff))


@pytest.mark.parametrize("idle", [False, True], ids=["polled", "idle"])
def test_ready_and_status_answer_in_time_when_the_database_stops_answering(proxy, api, monkeypatch, idle):
    """The connections stay up but nothing answers (PgBouncer with its PostgreSQL down, where a cancel is dropped and
    the server's statement_timeout never starts): /ready answers 503 within its deadline (server.READY_DEADLINE) and
    /v1/status within its own (STATUS_DEADLINE, from the checkout on: the scoped BEGIN of a connection used under a
    second ago, which skips the checkout's ping, included), polled every 0.2 s or after an idle; no thread is left
    waiting per probe, and once the database answers again /ready is 200."""
    from receiptdb import server
    c, app = api
    monkeypatch.setattr(server, "STATUS_DEADLINE", 3.0)
    assert c.get("/ready").status_code == 200 and c.get("/v1/status").status_code == 200

    def ours():  # the server's threads, not the proxy's (two per connection it carries)
        return sorted(t.name for t in threading.enumerate() if not t.name.startswith("proxy-"))
    threads = ours()
    if idle:
        time.sleep(1.2)  # past pooling.POOL_CHECK_IDLE: the checkout pings
    proxy.stall()
    try:
        end = time.monotonic() + 10
        seen = set()
        while time.monotonic() < end:
            for path in ("/v1/status", "/ready"):
                start = time.monotonic()
                r = c.get(path)
                took = time.monotonic() - start
                assert r.status_code == 503 and took < 6.0, (path, r.status_code, took)
                assert "unreachable" in r.json()["detail"]
                seen.add(path)
            time.sleep(0.2)
        assert seen == {"/v1/status", "/ready"}
        assert len(ours()) <= len(threads) + 2, (threads, ours())  # none left waiting per probe
    finally:
        proxy.unstall()
    deadline = time.monotonic() + 30
    while (r := c.get("/ready")).status_code != 200:
        assert time.monotonic() < deadline, r.text
        time.sleep(0.2)
    assert c.get("/v1/status").status_code == 200


def test_a_pool_starved_status_closes_no_connection(proxy, api, monkeypatch):
    """Every pooled connection held elsewhere: /v1/status waits for one at most STATUS_DEADLINE (the pool's timeout,
    capped), answers 503, and its deadline is armed only on a connection it holds, so none of the held ones (healthy,
    busy elsewhere) is shut down; once they are back, status is 200 on them."""
    from receiptdb import server
    c, app = api
    monkeypatch.setattr(server, "STATUS_DEADLINE", 1.0)
    assert c.get("/v1/status").status_code == 200
    pool = app.state.pool
    held = [pool.getconn(timeout=10) for _ in range(pool.max_size)]
    lost = pool.get_stats().get("connections_lost", 0)
    try:
        start = time.monotonic()
        r = c.get("/v1/status")
        took = time.monotonic() - start
        assert r.status_code == 503 and took < 3.0, (r.status_code, took)
        time.sleep(1.5)  # past the deadline: a timer armed by mistake would have fired by now
        for conn in held:
            assert not conn.closed and not conn.broken
            assert conn.execute("SELECT 1 AS one").fetchone()["one"] == 1  # still answered: never shut down
        # one comes back just before the deadline: the status that waited for it gets DEADLINE_FLOOR on it, not the
        # few milliseconds left, so it answers instead of shutting a healthy connection down
        real = Ledger.active_model
        monkeypatch.setattr(Ledger, "active_model", lambda self: (time.sleep(0.3), real(self))[1])  # a slower status
        timer = threading.Timer(0.9, pool.putconn, args=(held.pop(),))
        timer.start()
        r = c.get("/v1/status")
        timer.join()
        assert r.status_code == 200, r.text
    finally:
        for conn in held:
            pool.putconn(conn)
    assert pool.get_stats().get("connections_lost", 0) == lost
    assert c.get("/v1/status").status_code == 200

