"""OpenTelemetry tracing (roadmap M1-11), with an in-memory exporter: a server span per request with the
route template, a client span per statement, a span per cascade, and the caller's trace context honoured."""

import psycopg
import pytest

pytest.importorskip("opentelemetry.sdk")

from fastapi.testclient import TestClient  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

from receiptdb import Ledger, tracing  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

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
            yield c, exporter
    finally:
        tracing.shutdown()


def by_name(exporter, name):
    return [s for s in exporter.get_finished_spans() if s.name == name]


def test_requests_statements_and_cascades_are_spans(traced):
    c, exporter = traced
    src = c.post("/v1/sources", headers=H, json={"uri": "doc://t", "text": "x", "labels": L}).json()["id"]
    c.post("/v1/records", headers=H, json={"kind": "chunk", "payload": "p", "inputs": [src], "transform": "t@1"})
    exporter.clear()
    r = c.post("/v1/retract", headers={**H, "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
               json={"uri": "doc://t", "reason": "r"})
    assert r.status_code == 200
    (server,) = by_name(exporter, "POST /v1/retract")
    assert server.attributes["http.route"] == "/v1/retract" and server.attributes["http.response.status_code"] == 200
    assert server.attributes["receiptdb.request_id"] == r.headers["X-Request-ID"]
    assert format(server.context.trace_id, "032x") == "0af7651916cd43dd8448eb211c80319c"  # the caller's trace
    (cascade,) = by_name(exporter, "receiptdb.cascade")
    assert cascade.attributes["receiptdb.op"] == "retract" and cascade.attributes["receiptdb.records"] == 2
    assert cascade.parent.span_id == server.context.span_id
    queries = by_name(exporter, "db.query")
    assert queries and all(q.attributes["db.system"] == "postgresql" for q in queries)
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
        led = Ledger.connect(schema=SCHEMA)
        led.conn.execute("SELECT 1 AS one").fetchone()
        led.close()
        texts = [s.attributes.get("db.statement") for s in exporter.get_finished_spans() if s.name == "db.query"]
        assert "SELECT 1 AS one" in texts and all(t is not None for t in texts)
    finally:
        tracing.shutdown()


def test_off_by_default_costs_nothing():
    assert not tracing.enabled()
    with tracing.span("anything", x=1) as s:
        assert s is None
    assert tracing.extract({"traceparent": "x"}) is None
