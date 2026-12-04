"""M6-34 (a): a search route behind a transaction pooler runs in implicit transactions, each carrying the request's
settings (`pooling.scoped(..., implicit=True)`, the pool's guard cursor, `Ledger._ann_rows`' autocommit pipeline).

What must hold, from the server's side of the wire (`tests.helpers.StatementLog` reads the protocol and replays the
transaction-local settings): every data statement of a search, whatever its path (the index, an exact scan, the
filter-first scan, the short index scan's fallback, hybrid, memory; cold caches and warm), ran with the request's
`search_path`, timeouts and `transaction_read_only`; a tenant whose schema isn't the pool's default gets its own; a
write on the route is refused; an error mid-pipeline leaves the connection idle and the next request in its own
schema; the connection goes back to the pool disarmed; the results are the explicit transaction's. Enterprise's
recheck and its settle are proven in `ee/tests/test_pooled_search_recheck.py`."""

import contextlib
import os
import threading
from types import SimpleNamespace

import psycopg
import pytest
from psycopg.rows import dict_row

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

import receiptdb.ledger as ledger_mod  # noqa: E402
from receiptdb import HashEmbedder, Ledger, pooling, tracing  # noqa: E402
from receiptdb.memory import ReceiptMemory  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests import isolation  # noqa: E402
from tests.helpers import DIRECT_DSN, DSN, StatementLog, WireRelay, wait_for  # noqa: E402
from tests.test_memory import ScriptedModel  # noqa: E402

EMB = HashEmbedder("hash-bow@v1", dim=256)
L = {"trust": "verified", "license": "internal"}
DEFAULT = "receipt_test_pooled_default"  # the pool's schema: its session search_path on every backend it opens
TENANT = "receipt_test_pooled_tenant"  # a tenant's, indexed
EXACT = "receipt_test_pooled_exact"  # a tenant's with no index
KEYS = {"t": TENANT, "x": EXACT}


def _corpus(schema: str, prefix: str, index: bool) -> None:
    led = Ledger.connect(DIRECT_DSN, schema=schema)
    try:
        led.init_schema(reset=True)
        for group, n in (("a", 60), ("b", 60), ("c", 3)):
            src = led.put_source(group, f"doc://{prefix}/{group}", {**L, "readers": [f"group:{group}"]})
            led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"{prefix} {group} topic{i % 20} item {i}",
                                             "inputs": [src], "transform": "split@1"} for i in range(n)]), EMB)
        ReceiptMemory(led, EMB, ScriptedModel()).add("Alice is vegetarian. Alice lives in Oslo", "alice")
        if index:
            led.create_ann_index(EMB.model, EMB.dim)
    finally:
        led.close()


@pytest.fixture(scope="module")
def corpus():
    try:
        psycopg.connect(DIRECT_DSN).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    _corpus(DEFAULT, "D", True)
    _corpus(TENANT, "T", True)
    _corpus(EXACT, "X", False)


def _cold():
    ledger_mod._forget_search_cfg()
    for cache in (ledger_mod._SELECTIVE_CACHE, ledger_mod._DIM_CACHE, ledger_mod._DF_CACHE, ledger_mod._HALFVEC_OIDS):
        cache.clear()


def _switch(monkeypatch, fewer: bool):
    for var in ("RECEIPTDB_SEARCH_FEWER_MESSAGES", "RECEIPTDB_SEARCH_GENERIC_PLAN"):
        monkeypatch.setenv(var, "on" if fewer else "off")
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._generic_plan.cache_clear()


@contextlib.contextmanager
def served(monkeypatch, dsn: str, pool_size: int = 1, **kw):
    """The server under RECEIPTDB_POOLER=transaction on `dsn` (a relay, or a PgBouncer), its pool's schema DEFAULT,
    the keys "t" and "x" a tenant's (TENANT and EXACT), "k" the deployment's API key."""
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", str(pool_size))
    # The incarnation watch (M5-10) reads through this pool at the start and then every 5 s, in a transaction of its own
    # on DEFAULT: a tick inside a window these tests read from the wire is a statement that isn't the request's (and
    # round trips that aren't), which they'd meet only when the window ends 5 s or more after the start (a slow runner).
    # The start's read alone, then, as before M5-10's watch met these tests.
    monkeypatch.setenv("RECEIPTDB_INCARNATION_CHECK_SECONDS", "3600")
    app = create_app(dsn=dsn, schema=DEFAULT, api_key="k", embedder=EMB, memory_model=ScriptedModel())
    keys = {k: SimpleNamespace(id=k, key_id=k, tenant=None, schema=isolation.scoped(s),
                               scopes=frozenset({"read", "write", "admin"})) for k, s in KEYS.items()}
    app.state.key_authenticator = lambda request, authorization: keys[(authorization or "").removeprefix("Bearer ")]
    with TestClient(app, **kw) as api:
        wait_for(lambda: not any(t.name.startswith(("prepare-ledger", "ann-index-")) for t in threading.enumerate()),
                 "the server's background preparation to finish", timeout=30, interval=0.01)
        wait_for(lambda: (s := app.state.pool.get_stats())["pool_available"] >= s["pool_size"],
                 "the server's pool to open its connections", timeout=30, interval=0.01)
        yield api
    _cold()


def _path(schema: str) -> str:
    return f'"{isolation.scoped(schema)}", public'


def _expected(schema: str) -> dict:
    return {"search_path": _path(schema), "transaction_read_only": "on",
            **dict(pooling.timeouts_from_env(pooling.SERVER_DEFAULTS).settings())}


# (key, path, body, SELECTIVE_ROWS, the payloads' prefix): every path a search takes through `search_vector` and
# `search_hybrid`, and the memory search.
VARIANTS = {
    "index": ("t", "/v1/search", {"k": 5, "policy": {"principals": ["group:a"]}}, 10, "T a "),
    "index, cold caches": ("t", "/v1/search", {"k": 5, "policy": {"principals": ["group:b"]}}, 10, "T b "),
    "hybrid": ("t", "/v1/search", {"k": 5, "mode": "hybrid", "query": "topic3 item",
                                   "policy": {"principals": ["group:a"]}}, 10, "T a "),
    "exact, no index": ("x", "/v1/search", {"k": 5, "policy": {"principals": ["group:a"]}}, 10, "X a "),
    "filter-first": ("t", "/v1/search", {"k": 5, "policy": {"principals": ["group:b"]}}, 10 ** 9, "T b "),
    "short index scan, then exact": ("t", "/v1/search", {"k": 10, "policy": {"principals": ["group:c"]}}, 1, "T c "),
    "memory": ("t", "/v1/memory/search", {"query": "diet", "user_id": "alice"}, 10, "Alice "),
    "the pool's own schema": ("k", "/v1/search", {"k": 5, "policy": {"principals": ["group:a"]}}, 10, "D a "),
}


def _request(api, variant):
    key, path, body, _, _ = VARIANTS[variant]
    if path == "/v1/search":
        body = {"vector": EMB.embed("topic3 item"), "model": EMB.model, **body}
    r = api.post(path, json=body, headers={"Authorization": f"Bearer {key}"})
    assert r.status_code == 200, (variant, r.status_code, r.text[:300])
    return r.json()


def _payloads(variant, got) -> list[str]:
    if VARIANTS[variant][1] == "/v1/search":
        return [h["payload"] for h in got["hits"]]
    return [m["memory"] for m in got["results"]]


@pytest.mark.parametrize("fewer", [True, False], ids=["levers on", "levers off"])
@pytest.mark.parametrize("variant", list(VARIANTS))
def test_every_data_statement_carries_the_requests_settings(corpus, monkeypatch, variant, fewer):
    """Each search variant, as a tenant whose schema isn't the pool's (whose session search_path every backend has)
    and as the pool's own: every data statement the server received ran in a transaction whose local search_path,
    timeouts and transaction_read_only were the request's, none inside an explicit transaction; the hits are the
    caller's and the same as the explicit transaction's (the route as it was, `can_arm` refused)."""
    key, _, _, selective, prefix = VARIANTS[variant]
    schema = {"k": DEFAULT, **KEYS}[key]
    _switch(monkeypatch, fewer)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", selective)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)  # the threshold is the variant's, whatever the corpus
    log = StatementLog(DSN)
    try:
        with served(monkeypatch, log.dsn()) as api:
            _cold()
            with monkeypatch.context() as m:
                m.setattr(pooling, "can_arm", lambda conn: False)
                explicit = _request(api, variant)
            if variant == "index, cold caches":
                _cold()
            else:
                _request(api, variant)  # warm, as the explicit run left it
            if variant == "short index scan, then exact":
                ledger_mod._SELECTIVE_CACHE.clear()  # a short scan makes the caller's next searches filter-first
            since = log.stamp()
            got = _request(api, variant)
            ran = log.statements(since)
    finally:
        log.close()
    payloads = _payloads(variant, got)
    assert payloads and all(p.startswith(prefix) for p in payloads), (variant, payloads)
    assert got == explicit
    assert ran, "no statement reached the server"
    want = _expected(schema)
    wrong = [s for s in ran if s["explicit"] or {k: s["settings"].get(k) for k in want} != want]
    assert not wrong, (variant, want, wrong[:3])
    if variant == "short index scan, then exact":  # the fallback ran: the index scan and the exact one
        assert any("halfvec(256)" in s["sql"] for s in ran) and any("readable AS MATERIALIZED" in s["sql"] for s in ran)
    if variant == "exact, no index":
        assert not any("halfvec(256)" in s["sql"] for s in ran)


def test_a_pooled_indexed_search_on_the_wire(corpus, monkeypatch):
    """The warm indexed search through the server's pool under RECEIPTDB_POOLER=transaction, counted on the wire: one
    round trip with the levers on (the prelude, the settings and the search before one Sync; five before M6-34: BEGIN,
    the request's settings, the savepoint's pipeline, its end, COMMIT), two with them off (the search's settings
    are read each time, then the pipeline; nine before)."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(pooling, "POOL_CHECK_IDLE", 3600.0)
    for fewer, trips in ((True, 1), (False, 2)):
        _switch(monkeypatch, fewer)
        relay = WireRelay(DSN)
        try:
            with served(monkeypatch, relay.dsn()) as api:
                monkeypatch.setattr(ledger_mod, "_SEARCH_CFG_TTL", 3600.0)  # no settings re-read inside the count (1 s TTL: +1)
                assert relay.measure(lambda: _request(api, "index")) == trips, ("levers on" if fewer else "levers off")
        finally:
            relay.close()


def test_a_write_on_a_search_route_is_refused(corpus, monkeypatch):
    """A write on a search route's connection (here planted in the search) fails with 25006 and writes nothing: the
    prelude's transaction_read_only is the line a route opted in by mistake meets. A 500, not the 503 (and Retry-After)
    a read-only database answers: the scope re-raises it as `WriteOnSearchConnection`, a bug to fix, not to retry."""
    refused = []
    search = ledger_mod.Ledger.search_vector

    def writing(self, *a, **kw):
        try:
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('m634-planted', 'x')")
        except psycopg.errors.ReadOnlySqlTransaction as e:
            refused.append(e.sqlstate)
            raise
        return search(self, *a, **kw)
    monkeypatch.setattr(ledger_mod.Ledger, "search_vector", writing)
    log = StatementLog(DSN)
    try:
        with served(monkeypatch, log.dsn(), raise_server_exceptions=False) as api:
            r = api.post("/v1/search", json={"vector": EMB.embed("x"), "model": EMB.model, "k": 5},
                         headers={"Authorization": "Bearer t"})
            assert r.status_code == 500 and "Retry-After" not in r.headers, (r.status_code, r.headers)
    finally:
        log.close()
    assert refused == ["25006"]
    with psycopg.connect(DIRECT_DSN) as conn:
        assert conn.execute(f'SELECT count(*) FROM "{isolation.scoped(TENANT)}".settings WHERE key = %s',
                            ("m634-planted",)).fetchone()[0] == 0


def test_a_point_in_time_keyword_search_reads_only_behind_a_transaction_pooler(corpus, monkeypatch):
    """GK-6: a replay's keyword and hybrid searches weigh their terms by the exact passage count at their moment,
    read-only (`Ledger._passages_at`): on a search route's armed, read-only connection (RECEIPTDB_POOLER=transaction,
    RECEIPTDB_SEARCH_IMPLICIT on, the default) they answer 200, now and three hours ago, and write nothing (a
    checkpoint the replay wrote was a 500, `WriteOnSearchConnection`, in Fable's review of f88634b1). Past the window's
    bound with no checkpoint near, the answer is 503 `ReplayNotReady` with `Retry-After`."""
    import datetime as dt
    monkeypatch.setenv("RECEIPTDB_SEARCH_IMPLICIT", "on")
    with served(monkeypatch, DSN, raise_server_exceptions=False) as api:
        def replay(age: float, mode: str):
            as_of = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=age)).isoformat()
            return api.post("/v1/search", headers={"Authorization": "Bearer t"},
                            json={"k": 5, "mode": mode, "query": "topic3 item", "vector": EMB.embed("topic3 item"),
                                  "model": EMB.model, "policy": {"principals": ["group:a"], "as_of": as_of, "point_in_time": True}})
        for age in (0, 3 * 3600):  # now (the corpus is seconds old), and before it: nothing then
            for mode in ("keyword", "hybrid"):
                r = replay(age, mode)
                assert r.status_code == 200 and bool(r.json()["hits"]) is (age == 0), (age, mode, r.text[:300])
        monkeypatch.setattr(ledger_mod, "PASSAGE_WINDOW", 1)
        r = replay(0, "keyword")
        assert r.status_code == 503 and r.json()["error"] == "ReplayNotReady" and r.headers["Retry-After"], r.text
    with psycopg.connect(DIRECT_DSN) as conn:
        assert conn.execute(f'SELECT count(*) FROM "{isolation.scoped(TENANT)}".passage_totals').fetchone()[0] == 0


def test_an_error_mid_pipeline_then_the_next_request(corpus, monkeypatch):
    """The indexed search's pipeline fails (its settings statement divides by zero): the request is a 500, the pool's
    one connection comes back idle and disarmed, its backend keeps none of the request's settings, and the next
    request, the pool's own schema's, runs every statement in its own schema and gets its own rows."""
    _switch(monkeypatch, True)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    log = StatementLog(DSN)
    try:
        with served(monkeypatch, log.dsn(), raise_server_exceptions=False) as api:
            _request(api, "index")
            with monkeypatch.context() as m:
                for name in ("ANN_SETTINGS", "ANN_SETTINGS_GENERIC"):  # whichever the search sends
                    m.setattr(ledger_mod, name, "SELECT set_config('hnsw.ef_search', %(ef)s, true), 1 / 0")
                r = api.post("/v1/search", json={"vector": EMB.embed("topic3 item"), "model": EMB.model, "k": 5,
                                                 "policy": {"principals": ["group:a"]}},
                             headers={"Authorization": "Bearer t"})
                assert r.status_code != 200
            assert any("22012" in c.get("errors", []) for c in log.conns)  # it reached the server, in the pipeline
            with api.app.state.pool.connection() as conn:
                assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
                assert pooling.armed(conn) is None
                row = conn.execute("SELECT current_setting('search_path') AS p, "
                                   "current_setting('transaction_read_only') AS ro, "
                                   "current_setting('statement_timeout') AS st, "
                                   "current_setting('hnsw.ef_search', true) AS ef").fetchone()
                assert row["p"] == f"{isolation.scoped(DEFAULT)}, public" and row["ro"] == "off" and row["st"] == "0", row
                assert row["ef"] in (None, "", "40"), row
            since = log.stamp()
            got = _request(api, "the pool's own schema")
            ran = log.statements(since)
    finally:
        log.close()
    assert all(p.startswith("D a ") for p in _payloads("the pool's own schema", got))
    want = _expected(DEFAULT)
    assert ran and not [s for s in ran if {k: s["settings"].get(k) for k in want} != want]


def test_the_connection_goes_back_disarmed(corpus, monkeypatch):
    """`scoped` disarms the connection however the block ends, and the pool's `putconn` disarms anything returned
    armed: no request's prelude reaches the next request on that connection."""
    with served(monkeypatch, DSN, raise_server_exceptions=False) as api:
        pool = api.app.state.pool
        for boom in (False, True):
            with contextlib.suppress(ZeroDivisionError):
                with pool.connection() as conn, pooling.scoped(conn, isolation.scoped(TENANT), True, DEFAULT,
                                                               pooling.SERVER_DEFAULTS, implicit=True):
                    assert pooling.armed(conn) is not None
                    assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == isolation.scoped(TENANT)
                    if boom:
                        1 / 0
            assert pooling.armed(conn) is None
        conn = pool.getconn()
        pooling.arm(conn, isolation.scoped(TENANT), None)
        pool.putconn(conn)
        assert pooling.armed(conn) is None
        with pool.connection() as again:  # the one connection, unarmed: its statements carry nothing
            assert again is conn and again.execute("SELECT current_setting('transaction_read_only') AS ro"
                                                   ).fetchone()["ro"] == "off"
        r = api.post("/v1/search", json={"vector": EMB.embed("x"), "model": EMB.model, "k": 5},
                     headers={"Authorization": "Bearer t"})
        assert r.status_code == 200
        with pool.connection() as conn:
            assert pooling.armed(conn) is None


def _guarded(dsn: str, traced: bool = False):
    conn = psycopg.connect(dsn, autocommit=True, prepare_threshold=None, row_factory=dict_row,
                           cursor_factory=pooling.pool_cursor_class(traced))
    pooling.install_guard(conn)
    conn.execute(f'SET search_path TO "{isolation.scoped(DEFAULT)}", public')
    return conn


@pytest.mark.parametrize("traced", [False, True], ids=["plain", "under tracing's cursor"])
def test_the_guard_covers_every_way_a_statement_is_sent(corpus, traced):
    """On an armed connection: a statement alone, two explicit transactions one after the other, a savepoint rolled
    back, `executemany`, `stream`, a `COPY ... TO STDOUT` and a pipeline of the caller's each run with the request's
    settings (from the wire); a server-side cursor is refused; a write is refused (25006) in an explicit transaction
    too. The guard composes with tracing's cursor."""
    log = StatementLog(DSN)
    conn = _guarded(log.dsn(), traced)
    tenant = isolation.scoped(TENANT)
    try:
        assert pooling.can_arm(conn)
        with pooling.scoped(conn, tenant, True, isolation.scoped(DEFAULT), pooling.SERVER_DEFAULTS, implicit=True):
            since = log.stamp()
            assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
            for _ in range(2):
                with conn.transaction():
                    assert conn.execute("SELECT count(*) AS n FROM records").fetchone()["n"] > 100
                    assert conn.execute("SELECT current_setting('transaction_read_only') AS ro").fetchone()["ro"] == "on"
            with conn.transaction():
                with contextlib.suppress(psycopg.errors.DivisionByZero), conn.transaction():
                    conn.execute("SELECT 1 / 0")
                assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == tenant
                with pytest.raises(psycopg.errors.ReadOnlySqlTransaction), conn.transaction():
                    conn.execute("INSERT INTO settings (key, value) VALUES ('m634-planted', 'x')")
            with conn.cursor() as cur:
                cur.executemany("SELECT %s::int AS n FROM records LIMIT 1", [(1,), (2,)])
                assert [r["s"] for r in cur.stream("SELECT current_schema() AS s FROM records LIMIT 2")] == [tenant] * 2
                with cur.copy("COPY (SELECT id FROM records LIMIT 3) TO STDOUT") as copy:
                    assert len(list(copy.rows())) == 3
            with conn.pipeline():
                cur = conn.execute("SELECT current_schema() AS s")
            assert cur.fetchone()["s"] == tenant
            with pytest.raises(psycopg.ProgrammingError, match="server-side cursor"):
                with conn.cursor("named") as named:
                    named.execute("SELECT 1")
            ran = log.statements(since)
        assert conn.execute("SELECT current_schema() AS s").fetchone()["s"] == isolation.scoped(DEFAULT)  # disarmed
    finally:
        conn.close()
        log.close()
    want = _expected(TENANT)
    assert len(ran) == 13, ran  # every statement above, the COPY, the stream's and executemany's two included
    wrong = [s for s in ran if {k: s["settings"].get(k) for k in want} != want]
    assert not wrong, wrong[:3]


def test_a_connection_without_the_guard_keeps_the_explicit_transaction(corpus):
    """`implicit` arms only a connection whose every statement goes through the guard: a plain one (no guard cursor,
    no guard server cursor) gets the request's explicit transaction, as before."""
    with psycopg.connect(DSN, autocommit=True, row_factory=dict_row) as conn:
        assert not pooling.can_arm(conn)
        with pooling.scoped(conn, isolation.scoped(TENANT), True, implicit=True):
            assert pooling.armed(conn) is None
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
    conn = _guarded(DSN)
    try:
        conn.server_cursor_factory = psycopg.ServerCursor
        assert not pooling.can_arm(conn)
    finally:
        conn.close()


def test_a_traced_statement_on_an_armed_connection_spans_its_round_trip(corpus):
    """Tracing's cursor sits over the guard (`pool_cursor_class`): an armed statement's span holds the pipeline's round
    trip and its error, not only the queueing (Fable's read of #245, finding 4)."""
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    exporter = InMemorySpanExporter()
    assert tracing.configure(exporter=exporter)
    conn = _guarded(DSN, traced=True)
    try:
        with pooling.scoped(conn, isolation.scoped(TENANT), True, implicit=True, timeouts=pooling.SERVER_DEFAULTS):
            conn.execute("SELECT pg_sleep(0.2)")
            with pytest.raises(psycopg.errors.DivisionByZero):
                conn.execute("SELECT 1 / 0")
    finally:
        conn.close()
        spans = [s for s in exporter.get_finished_spans() if s.name == "db.query"]
        tracing.shutdown()
    slept, failed = spans[-2], spans[-1]
    assert slept.end_time - slept.start_time >= 0.2e9
    assert not failed.status.is_ok


def test_off_the_search_routes_keep_their_transaction(corpus, monkeypatch):
    """RECEIPTDB_SEARCH_IMPLICIT=off, the way back for a pooler that mishandles pipelines: a search through the server
    runs in its explicit transaction again, every statement of it inside one."""
    monkeypatch.setenv("RECEIPTDB_SEARCH_IMPLICIT", "off")
    log = StatementLog(DSN)
    try:
        with served(monkeypatch, log.dsn()) as api:
            _request(api, "index")
            since = log.stamp()
            _request(api, "index")
            ran = log.statements(since)
    finally:
        log.close()
    assert ran and all(s["explicit"] for s in ran), ran[:3]


def test_only_the_armed_connections_own_25006_is_a_write_on_a_search_route(corpus):
    """A write on the armed connection is `WriteOnSearchConnection` (a 500); another connection's 25006 inside the same
    block (a standby's, a database set read-only) stays itself, the 503 that is retried. psycopg's `Error.pgconn` is
    set only by a connection attempt, so the guard marks its own (#245's identity check never matched; #248's 503 then
    answered a search route's bug as a read-only database)."""
    conn = _guarded(DSN)
    other = psycopg.connect(DIRECT_DSN, autocommit=True)
    try:
        other.execute("SET default_transaction_read_only = on")
        with pytest.raises(pooling.WriteOnSearchConnection):
            with pooling.scoped(conn, isolation.scoped(TENANT), True, implicit=True):
                conn.execute("INSERT INTO settings (key, value) VALUES ('m634-own', 'x')")
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            with pooling.scoped(conn, isolation.scoped(TENANT), True, implicit=True):
                other.execute(f'INSERT INTO "{isolation.scoped(TENANT)}".settings (key, value) VALUES (%s, %s)',
                              ("m634-other", "x"))
    finally:
        other.close()
        conn.close()


def test_scoped_refuses_a_connection_already_armed(corpus):
    """A block inside a search route's on its connection would run in the outer prelude's schema, read-only: refused."""
    conn = _guarded(DSN)
    try:
        with pooling.scoped(conn, isolation.scoped(TENANT), True, implicit=True):
            for implicit in (True, False):
                with pytest.raises(psycopg.ProgrammingError, match="armed"):
                    with pooling.scoped(conn, isolation.scoped(DEFAULT), True, implicit=implicit):
                        pass
    finally:
        conn.close()


def test_through_a_real_pgbouncer_tenants_never_meet(corpus, monkeypatch):
    """Through PgBouncer in transaction mode, four pool connections over its smaller pool of backends: a tenant's and
    the pool's own searches, concurrently, each get their own rows only; one round trip each on the wire; and the
    pooler's backends keep none of the requests' settings afterwards."""
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    from tests.test_pooling import same_database
    same_database(pooled, DIRECT_DSN)
    _switch(monkeypatch, True)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(pooling, "POOL_CHECK_IDLE", 3600.0)
    errors = []
    relay = WireRelay(pooled)
    try:
        with served(monkeypatch, relay.dsn(), pool_size=4) as api:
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
                       [("index", "T a "), ("the pool's own schema", "D a "), ("hybrid", "T a "), ("memory", "Alice ")]]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert not errors, errors[:5]
            monkeypatch.setattr(ledger_mod, "_SEARCH_CFG_TTL", 3600.0)  # no settings re-read inside the count (1 s TTL: +1)
            assert relay.measure(lambda: _request(api, "index")) == 1
    finally:
        relay.close()
    for _ in range(8):
        with psycopg.connect(pooled, autocommit=True, prepare_threshold=None) as conn:
            row = conn.execute("SELECT current_setting('transaction_read_only'), current_setting('statement_timeout'), "
                               "current_setting('enable_sort'), current_setting('hnsw.ef_search', true)").fetchone()
            assert row[:3] == ("off", "0", "on") and row[3] in (None, "", "40"), row
