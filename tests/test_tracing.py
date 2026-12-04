"""OpenTelemetry tracing (roadmap M1-11), with an in-memory exporter: a server span per request with the
route template, a client span per statement, a span per cascade, and the caller's trace context honoured."""

import threading

import psycopg
import pytest

pytest.importorskip("opentelemetry.sdk")

from fastapi.testclient import TestClient  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

from receiptdb import Ledger, config, tracing  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests.helpers import stop_incarnation_watch  # noqa: E402

SCHEMA = "receipt_test_tracing"
H = {"Authorization": "Bearer k"}
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def traced(monkeypatch):
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    exporter = InMemorySpanExporter()
    monkeypatch.delenv("RECEIPTDB_TRACING_STATEMENTS", raising=False)
    assert tracing.configure(exporter=exporter)
    try:
        with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
            stop_incarnation_watch(c.app)  # its reads are root spans of their own: none but the test's below
            yield c, exporter
    finally:
        tracing.shutdown()


def by_name(exporter, name, trace_id=None):
    """The finished spans called `name`; with `trace_id`, only that trace's. The server's background threads (the
    incarnation watch reads through the pool every few seconds) trace their statements too, each a root span of its
    own trace, and one can finish between a test's `clear()` and its assertions: a test reads its own trace only."""
    return [s for s in exporter.get_finished_spans()
            if s.name == name and (trace_id is None or s.context.trace_id == trace_id)]


def background_statement():
    """A statement's span from another thread, a root as the incarnation watch's are: what a test must not read."""
    def run():
        with tracing.span("db.query", "client", **{"db.system": "postgresql", "db.operation": "SELECT",
                                                   "test.background": True}):
            pass
    t = threading.Thread(target=run)
    t.start()
    t.join()


def test_requests_statements_and_cascades_are_spans(traced):
    c, exporter = traced
    src = c.post("/v1/sources", headers=H, json={"uri": "doc://t", "text": "x", "labels": L}).json()["id"]
    c.post("/v1/records", headers=H, json={"kind": "chunk", "payload": "p", "inputs": [src], "transform": "t@1"})
    exporter.clear()
    background_statement()  # the flake of 2026-12-04: a watch's root span among the request's (AttributeError on .parent)
    trace = 0x0af7651916cd43dd8448eb211c80319c
    r = c.post("/v1/retract", headers={**H, "traceparent": f"00-{trace:032x}-b7ad6b7169203331-01"},
               json={"uri": "doc://t", "reason": "r"})
    assert r.status_code == 200
    (server,) = by_name(exporter, "POST /v1/retract", trace)
    assert server.attributes["http.route"] == "/v1/retract" and server.attributes["http.response.status_code"] == 200
    assert server.attributes["receiptdb.request_id"] == r.headers["X-Request-ID"]
    assert format(server.context.trace_id, "032x") == "0af7651916cd43dd8448eb211c80319c"  # the caller's trace
    (cascade,) = by_name(exporter, "receiptdb.cascade", trace)
    assert cascade.attributes["receiptdb.op"] == "retract" and cascade.attributes["receiptdb.records"] == 2
    assert cascade.parent.span_id == server.context.span_id
    queries = by_name(exporter, "db.query", trace)
    # The request's statements, all in its trace: as many as it sends (behind the transaction pooler two more, the
    # session's settings set in the transaction and the statement timeout read before its own), and outside the trace
    # only the background span the test made: a request statement that lost its parent would be a second root.
    assert len(queries) == (9 if config.get("RECEIPTDB_POOLER") == "transaction" else 7)
    roots = [s for s in by_name(exporter, "db.query") if s.parent is None]
    assert [s.attributes.get("test.background") for s in roots] == [True]
    assert all(q.attributes["db.system"] == "postgresql" for q in queries)
    assert {q.attributes["db.operation"] for q in queries} >= {"SELECT", "WITH"}  # the cascade's UPDATE is a WITH RECURSIVE
    assert all("db.statement" not in q.attributes for q in queries)  # statements off by default
    assert any(q.parent.span_id == cascade.context.span_id for q in queries)  # the cascade's statements sit under it


def test_statement_text_is_opt_in(monkeypatch):
    try:
        Ledger.connect(schema=SCHEMA).init_schema()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    exporter = InMemorySpanExporter()
    monkeypatch.setenv("RECEIPTDB_TRACING_STATEMENTS", "on")
    tracing.configure(exporter=exporter)
    try:
        with tracing.span("test") as root:  # a trace of the test's own: another thread's statements aren't in it
            led = Ledger.connect(schema=SCHEMA)
            led.conn.execute("SELECT 1 AS one").fetchone()
            led.close()
        texts = [s.attributes.get("db.statement") for s in by_name(exporter, "db.query", root.context.trace_id)]
        assert "SELECT 1 AS one" in texts and all(t is not None for t in texts)
    finally:
        tracing.shutdown()


def test_off_by_default_costs_nothing():
    assert not tracing.enabled()
    with tracing.span("anything", x=1) as s:
        assert s is None
    assert tracing.extract({"traceparent": "x"}) is None
