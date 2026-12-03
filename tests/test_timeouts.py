"""Statement, lock and idle timeouts, the cascades' own ceiling, and retryable errors (roadmap M1-06;
issue hunt H-016 and FB-11). Each server test builds an app with the timeouts in the environment and
makes a route slow by patching a ledger method, so the tests hold in both RECEIPTDB_POOLER modes."""

import threading
import time


import psycopg
import psycopg.errors
import pytest
from fastapi.testclient import TestClient

import receiptdb.server as server
from receiptdb import Ledger, migrate
from tests.helpers import DSN, stop_incarnation_watch
from receiptdb.pooling import Timeouts, timeouts_from_env

SCHEMA = "receipt_test_timeouts"
KEY = "k"
H = {"Authorization": f"Bearer {KEY}"}
L = {"trust": "verified", "license": "internal"}


def _ledger():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


@pytest.fixture
def api(monkeypatch):
    """An app with short timeouts; `api.env(...)` sets them before the app starts."""
    _ledger().close()
    monkeypatch.setenv("RECEIPTDB_STATEMENT_TIMEOUT", "0.6")
    monkeypatch.setenv("RECEIPTDB_LOCK_TIMEOUT", "0.2")  # below the statement timeout: a lock wait is reported as such
    monkeypatch.setenv("RECEIPTDB_IDLE_IN_TRANSACTION_TIMEOUT", "0.3")
    monkeypatch.setenv("RECEIPTDB_CASCADE_TIMEOUT", "0.3")

    def make():
        return TestClient(server.create_app(schema=SCHEMA, api_key=KEY), raise_server_exceptions=False)
    return make


def source(c, uri="doc://t"):
    r = c.post("/v1/sources", headers=H, json={"uri": uri, "text": "a note", "labels": L})
    assert r.status_code == 200, r.text
    return r.json()["id"]


def test_defaults_and_environment():
    t = timeouts_from_env()
    assert t == Timeouts()  # the library: no limits unless the environment says so
    assert Timeouts(statement=30, lock=5, idle=60).settings() == [
        ("statement_timeout", "30000ms"), ("lock_timeout", "5000ms"), ("idle_in_transaction_session_timeout", "60000ms")]
    assert Timeouts(statement=0).settings() == [("statement_timeout", "0")]


def test_a_slow_statement_is_a_retryable_503(api, monkeypatch):
    def slow(self, *a, **k):
        self.conn.execute("SELECT pg_sleep(2)")
    monkeypatch.setattr(Ledger, "put_source", slow)
    with api() as c:
        r = c.post("/v1/sources", headers=H, json={"uri": "doc://slow", "text": "x", "labels": L})
        assert r.status_code == 503 and r.json()["error"] == "StatementTimeout", r.text
        assert r.headers["Retry-After"] == "1" and "RECEIPTDB_STATEMENT_TIMEOUT" in r.json()["detail"]
        assert c.get("/ready").status_code == 200  # the connection is fine afterwards


def test_waiting_for_a_lock_is_a_retryable_503(api):
    holder = psycopg.connect(DSN, autocommit=False)
    schema = Ledger.connect(schema=SCHEMA).schema()
    try:
        holder.execute(f"LOCK TABLE {schema}.records IN ACCESS EXCLUSIVE MODE")
        with api() as c:
            r = c.post("/v1/sources", headers=H, json={"uri": "doc://locked", "text": "x", "labels": L})
            assert r.status_code == 503 and r.json()["error"] == "Busy", r.text
            assert "RECEIPTDB_LOCK_TIMEOUT" in r.json()["detail"] and r.headers["Retry-After"] == "1"
    finally:
        holder.rollback()
        holder.close()


def test_a_session_idle_in_a_transaction_is_ended(api, monkeypatch):
    def stuck(self, *a, **k):
        with self.conn.transaction():
            self.conn.execute("SELECT 1")
            time.sleep(0.8)  # idle inside the transaction for longer than the timeout
            self.conn.execute("SELECT 1")
    monkeypatch.setattr(Ledger, "put_source", stuck)
    with api() as c:
        r = c.post("/v1/sources", headers=H, json={"uri": "doc://idle", "text": "x", "labels": L})
        assert r.status_code == 503, r.text
        assert c.get("/ready").status_code == 200  # the pool replaced the ended connection


def test_a_cascade_has_its_own_ceiling_and_a_clear_error(api, monkeypatch):
    from receiptdb.ledger import _StatusCascade

    def slow_enqueue(self):
        self.conn.execute("SELECT pg_sleep(1)")  # inside the cascade's transaction
    monkeypatch.setattr(_StatusCascade, "enqueue_rederive", slow_enqueue)
    with api() as c:
        src = source(c, "doc://cascade")
        c.post("/v1/records/batch", headers=H, json={"items": [{"kind": "chunk", "payload": "p", "inputs": [src],
                                                               "transform": "t@1"}]})
        r = c.post("/v1/retract", headers=H, json={"uri": "doc://cascade", "reason": "r"})
        assert r.status_code == 504 and r.json()["error"] == "CascadeTimeout", r.text
        assert "RECEIPTDB_CASCADE_TIMEOUT" in r.json()["detail"] and "nothing changed" in r.json()["detail"]
        assert c.get(f"/v1/records/{src}", headers=H).json()["status"] == "active"  # rolled back
    # The ceiling is separate: a cascade may outlast the statement timeout.
    monkeypatch.setenv("RECEIPTDB_STATEMENT_TIMEOUT", "0.2")
    monkeypatch.setenv("RECEIPTDB_CASCADE_TIMEOUT", "5")
    monkeypatch.setattr(_StatusCascade, "enqueue_rederive", lambda self: self.conn.execute("SELECT pg_sleep(0.5)"))
    with api() as c:
        r = c.post("/v1/retract", headers=H, json={"uri": "doc://cascade", "reason": "r"})
        assert r.status_code == 200, r.text
        assert c.get(f"/v1/records/{src}", headers=H).json()["status"] == "retracted"


@pytest.mark.parametrize("error", [psycopg.errors.DiskFull, psycopg.errors.OutOfMemory, psycopg.errors.TooManyConnections])
def test_a_database_out_of_resources_is_a_retryable_503(api, monkeypatch, error):
    """Issue hunt H-016: SQLSTATE class 53 clears when an operator acts, so clients should retry."""
    def fail(*a, **k):
        raise error("simulated")
    monkeypatch.setattr(Ledger, "put_source", fail)
    with api() as c:
        r = c.post("/v1/sources", headers=H, json={"uri": "doc://full", "text": "x", "labels": L})
        assert r.status_code == 503 and r.headers["Retry-After"] == "5", r.text
        assert "out of resources" in r.json()["detail"]


def test_a_remote_grounding_check_holds_no_connection(api, monkeypatch):
    """Issue hunt FB-11: while the model answers, every pooled connection is back in the pool."""
    from receiptdb.grounding import LexicalGrounding
    seen = {}

    class Remote(LexicalGrounding):
        remote = True

        def __call__(self, answer, passages):
            stats = seen["app"].state.pool.get_stats()
            seen["during"] = (stats["pool_available"], stats["pool_size"])
            seen["passages"] = passages
            return super().__call__(answer, passages)

    monkeypatch.setattr(server, "_grounding_from_env", lambda: Remote())
    with api() as c:
        seen["app"] = c.app
        stop_incarnation_watch(c.app)  # `during` counts the whole pool: the request's connections alone
        src = source(c, "doc://ground")
        (chunk,) = c.post("/v1/records/batch", headers=H, json={"items": [
            {"kind": "chunk", "payload": "Monitors up to $300 need no approval.", "inputs": [src], "transform": "t@1"}]}
        ).json()["ids"]
        r = c.post("/v1/answers", headers=H, json={"question": "limit?", "answer": "Monitors up to $300 need no approval.",
                                                   "inputs": [chunk], "transform": "a@1"})
        assert r.status_code == 200 and r.json()["grounding"]["grounded"] is True, r.text
        assert seen["during"][0] == seen["during"][1], seen  # no connection checked out during the model call
        assert seen["passages"] == ["Monitors up to $300 need no approval."]
        rid = r.json()["id"]
        assert c.get(f"/v1/records/{rid}", headers=H).json()["meta"]["grounding"]["grounded"] is True
        seen.pop("during")
        r = c.post(f"/v1/answers/{rid}/grounding", headers=H)
        assert r.status_code == 200 and seen["during"][0] == seen["during"][1]


def test_the_library_takes_timeouts_from_the_environment(monkeypatch):
    _ledger().close()
    monkeypatch.setenv("RECEIPTDB_STATEMENT_TIMEOUT", "0.1")
    monkeypatch.setenv("RECEIPTDB_CASCADE_TIMEOUT", "2")
    led = Ledger.connect(schema=SCHEMA)
    try:
        assert led.conn.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "100ms"
        assert led.cascade_timeout == 2.0
        with pytest.raises(psycopg.errors.QueryCanceled):
            led.conn.execute("SELECT pg_sleep(0.5)")
        # A migration runs to completion whatever the statement timeout (lock_timeout still applies).
        n = migrate.latest_version()
        steps = [*migrate.migrations(), (n + 1, f"{n + 1:04d}_slow.sql", "SELECT pg_sleep(0.4)")]
        monkeypatch.setattr(migrate, "migrations", lambda package="receiptdb", folder="migrations": steps)
        led.init_schema()
        assert migrate.version(led.conn) == n + 1
    finally:
        led.close()


def test_model_clients_are_bounded(monkeypatch):
    from receiptdb.llm import OpenAIChat, chat_from_spec
    monkeypatch.setenv("RECEIPTDB_MODEL_TIMEOUT", "7")
    chat = chat_from_spec("ollama:x")
    assert isinstance(chat, OpenAIChat) and chat.client.timeout.read == 7.0
    try:
        import anthropic  # noqa: F401
    except ImportError:
        return
    chat = chat_from_spec("anthropic:claude-opus-5-5")
    assert float(chat.client.timeout) == 7.0


def test_the_sdk_model_clients_are_bounded_as_every_outbound_call(monkeypatch):
    """GB-16's SDK gap: the Anthropic SDK retried twice (three times the timeout) and read an answer whole, however
    slowly its headers came; botocore tried three times. Now: no retries, each request whole within
    RECEIPTDB_MODEL_TIMEOUT through the SDK's own HTTP library (a server dripping its headers is cut off there), its
    answer 16 MiB at most; Bedrock one attempt."""
    from receiptdb.llm import BedrockChat, chat_from_spec
    from tests.test_webhooks import _Dripper
    anthropic = pytest.importorskip("anthropic")
    monkeypatch.setenv("RECEIPTDB_MODEL_TIMEOUT", "0.5")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-not-a-key")
    server = _Dripper(n=1)
    try:
        monkeypatch.setenv("ANTHROPIC_BASE_URL", server.url.rstrip("/"))
        chat = chat_from_spec("anthropic:claude-opus-5-5")
        assert chat.client.max_retries == 0
        started = time.monotonic()
        with pytest.raises(anthropic.APITimeoutError):
            chat.json("s", "c", {"type": "object"})
        assert time.monotonic() - started < 2 and server.served == 1  # one try, cut at the deadline
    finally:
        server.close()
    import http.server
    import threading as _threading

    class Huge(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["content-length"]))
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.end_headers()
            try:
                for _ in range(400):  # 25 MiB, past the cap
                    self.wfile.write(b" " * 65536)
            except OSError:
                pass

        def log_message(self, *a):
            pass
    huge = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Huge)
    _threading.Thread(target=huge.serve_forever, daemon=True).start()
    try:
        monkeypatch.setenv("RECEIPTDB_MODEL_TIMEOUT", "20")
        monkeypatch.setenv("ANTHROPIC_BASE_URL", f"http://127.0.0.1:{huge.server_address[1]}")
        with pytest.raises(anthropic.APIConnectionError):
            chat_from_spec("anthropic:claude-opus-5-5").json("s", "c", {"type": "object"})
    finally:
        huge.shutdown()
    # The guard is in place by its shape too, and an SDK whose HTTP library can't be told keeps its own client
    from receiptdb import llm, outbound
    assert outbound.guarded(chat.client._client)
    import types as _types
    assert llm._sdk_http(_types.SimpleNamespace(__name__="sdk"), 7) == {}
    assert set(llm._sdk_http(anthropic, 7)) == {"http_client"}
    # Bedrock: what botocore is configured with (boto3 itself isn't needed to see it)
    import sys
    import types
    made = {}
    boto3 = types.SimpleNamespace(client=lambda service, region_name=None, config=None: made.setdefault("config", config))
    botocore_config = types.SimpleNamespace(Config=lambda **kw: kw)
    monkeypatch.setitem(sys.modules, "boto3", boto3)
    monkeypatch.setitem(sys.modules, "botocore", types.SimpleNamespace(config=botocore_config))
    monkeypatch.setitem(sys.modules, "botocore.config", botocore_config)
    BedrockChat("m", "eu-west-1", timeout=7)
    assert made["config"] == {"connect_timeout": 10, "read_timeout": 7,
                              "retries": {"total_max_attempts": 1, "mode": "standard"}}


@pytest.mark.timing
def test_concurrent_requests_each_get_the_timeout(api, monkeypatch):
    """Several slow requests at once: each is cut at the timeout, none hangs the others. The sleep is long and the
    bound well under it, so a loaded runner can't fail it (2.26 s against 2.0 on a slow CI leg, #164) while a request
    that waited the sleep out still would."""
    def slow(self, *a, **k):
        self.conn.execute("SELECT pg_sleep(5)")
    monkeypatch.setattr(Ledger, "put_source", slow)
    codes = []
    with api() as c:
        def one():
            codes.append(c.post("/v1/sources", headers=H, json={"uri": "doc://x", "text": "x", "labels": L}).status_code)
        threads = [threading.Thread(target=one) for _ in range(4)]
        started = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert codes == [503] * 4 and time.perf_counter() - started < 4.0
    # A request cut at the timeout can leave its session sleeping behind a pooler: wait for the sleeps to end, so the
    # next test's connections aren't the ones still busy (a lock test then read "Unavailable" for "Busy", #172)
    with psycopg.connect(DSN, autocommit=True) as watch:
        deadline = time.monotonic() + 15
        while watch.execute("SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep(5)%'"
                            " AND state = 'active' AND pid <> pg_backend_pid()").fetchone()[0]:
            assert time.monotonic() < deadline, "the slow requests' sessions were still sleeping after 15 s"
            time.sleep(0.2)
