"""Structured logs with request IDs (roadmap M1-09): JSON or text lines, X-Request-ID honoured and echoed,
every record of a request carrying its ID, and one access line per request with documented fields."""

import io
import json
import logging

import psycopg
import pytest
from fastapi.testclient import TestClient

from receiptdb import Ledger, logs
from receiptdb.server import create_app

SCHEMA = "receipt_test_logs"
H = {"Authorization": "Bearer k"}


@pytest.fixture
def captured(monkeypatch):
    """The app with JSON logging into a buffer; returns (client, lines())."""
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    buffer = io.StringIO()
    monkeypatch.setenv("RECEIPTDB_LOG_FORMAT", "json")
    handler = logs.configure(stream=buffer)
    try:
        with TestClient(create_app(schema=SCHEMA, api_key="k"), raise_server_exceptions=False) as c:
            yield c, lambda: [json.loads(line) for line in buffer.getvalue().splitlines() if line.startswith("{")]
    finally:
        logging.getLogger().removeHandler(handler)


def test_request_ids_are_honoured_generated_and_echoed(captured):
    c, lines = captured
    r = c.get("/v1/status", headers={**H, "X-Request-ID": "client-abc-123"})
    assert r.headers["X-Request-ID"] == "client-abc-123"
    r = c.get("/v1/status", headers=H)
    generated = r.headers["X-Request-ID"]
    assert len(generated) == 32 and generated != "client-abc-123"
    r = c.get("/v1/status", headers={**H, "X-Request-ID": "bad id with spaces"})
    assert r.headers["X-Request-ID"] != "bad id with spaces"  # unusable: replaced
    r = c.get("/v1/records/nope", headers={**H, "X-Request-ID": "req-404"})
    assert r.status_code == 404 and r.headers["X-Request-ID"] == "req-404"  # handled errors echo it too
    access = [line for line in lines() if line.get("event") == "request"]
    assert [a["request_id"] for a in access][:1] == ["client-abc-123"]
    first = access[0]
    assert first["method"] == "GET" and first["route"] == "/v1/status" and first["status"] == 200
    assert first["logger"] == "receiptdb.access" and isinstance(first["duration_ms"], float) and first["ts"].endswith("+00:00")


def test_every_record_of_a_request_carries_its_id(captured, monkeypatch):
    c, lines = captured
    inner = logging.getLogger("receiptdb.ledger")

    def chatty(self, *a, **k):
        inner.warning("inside the request")
        raise ValueError("boom")
    monkeypatch.setattr(Ledger, "put_source", chatty)
    r = c.post("/v1/sources", headers={**H, "X-Request-ID": "req-42"},
               json={"uri": "doc://a", "text": "x", "labels": {"trust": "verified", "license": "internal"}})
    assert r.status_code == 500  # Starlette's own 500 carries no header; the log lines carry the ID
    ours = [line for line in lines() if line.get("request_id") == "req-42"]
    assert any(line["msg"] == "inside the request" and line["level"] == "warning" for line in ours)
    assert any(line.get("event") == "request" and line["status"] == 500 for line in ours)
    assert any(line["level"] == "error" and "ValueError: boom" in line.get("exc", "") for line in ours)
    assert logs.REQUEST_ID.get() is None  # reset after the request


def test_probes_and_scrapes_are_not_access_logged(captured):
    c, lines = captured
    c.get("/health"), c.get("/ready"), c.get("/metrics")
    assert not [line for line in lines() if line.get("event") == "request"]


def test_text_format_and_uvicorn_routing():
    buffer = io.StringIO()
    handler = logs.configure(level="info", fmt="text", stream=buffer)
    try:
        logging.getLogger("uvicorn.error").info("started")  # uvicorn's loggers go through the same handler
        logging.getLogger("receiptdb.test").warning("hello", extra={"tenant": "acme"})
        text = buffer.getvalue()
        assert "INFO uvicorn.error [-] started" in text and "WARNING receiptdb.test [-] hello tenant=acme" in text
        assert logging.getLogger("uvicorn.access").disabled
        handler2 = logs.configure(level="info", fmt="text", stream=buffer)  # idempotent: one handler of ours
        assert handler2 is not handler and sum(getattr(h, "_receiptdb", False) for h in logging.getLogger().handlers) == 1
    finally:
        for h in list(logging.getLogger().handlers):
            if getattr(h, "_receiptdb", False):
                logging.getLogger().removeHandler(h)
    with pytest.raises(ValueError, match="RECEIPTDB_LOG_FORMAT"):
        logs.configure(fmt="xml")


def test_json_lines_carry_exceptions_and_extras():
    buffer = io.StringIO()
    handler = logs.configure(level="info", fmt="json", stream=buffer)
    try:
        try:
            1 / 0
        except ZeroDivisionError:
            logging.getLogger("receiptdb.test").exception("failed", extra={"schema": "t1"})
        line = json.loads(buffer.getvalue().strip().splitlines()[-1])
        assert line["level"] == "error" and line["schema"] == "t1" and "ZeroDivisionError" in line["exc"]
        assert "request_id" not in line
    finally:
        logging.getLogger().removeHandler(handler)


def test_httpx_request_lines_are_shown_at_debug_only_with_the_query_cut():
    """BS-9: httpx's INFO line carries the URL whole, a SAS token's `sig` in its query."""
    import httpx

    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    try:
        for level, shown in (("warning", False), ("info", False), ("debug", True)):
            buffer = io.StringIO()
            logs.configure(level=level, fmt="text", stream=buffer)
            client.get("https://acct.blob.core.windows.net/docs/a.md?sv=2024&sig=SECRET")
            text = buffer.getvalue()
            assert "SECRET" not in text and "sig=" not in text
            assert ("HTTP Request: GET https://acct.blob.core.windows.net/docs/a.md?… " in text) is shown, level
        logs.configure(level="debug", fmt="text", stream=io.StringIO())  # idempotent: one filter of ours
        assert sum(isinstance(f, logs.QueryCutFilter) for f in logging.getLogger("httpx").filters) == 1
        assert logs.cut_query("for url 'https://h/x?sig=S'") == "for url 'https://h/x?…'"
    finally:
        for h in list(logging.getLogger().handlers):
            if getattr(h, "_receiptdb", False):
                logging.getLogger().removeHandler(h)


def test_a_text_line_escapes_control_characters_and_keeps_the_traceback():
    """GB-15: a value in a text line (a caller's `%0A` in a path parameter, say) can't start a line of its own."""
    buffer = io.StringIO()
    handler = logs.configure(level="info", fmt="text", stream=buffer)
    try:
        logging.getLogger("receiptdb.test").warning("got %s", "alice\nFAKE ERROR forged\r\x1b[31m",
                                                     extra={"tenant": "a\nb"})
        try:
            1 / 0
        except ZeroDivisionError:
            logging.getLogger("receiptdb.test").exception("failed")
        lines = buffer.getvalue().splitlines()
        assert lines[0].endswith("got alice\\nFAKE ERROR forged\\r\\x1b[31m tenant=a\\nb"), lines[0]
        assert "failed" in lines[1] and lines[2] == "Traceback (most recent call last):"
        assert lines[-1] == "ZeroDivisionError: division by zero"
    finally:
        logging.getLogger().removeHandler(handler)


def test_a_text_traceback_escapes_the_exceptions_own_text():
    """An exception's message often quotes what a caller sent (PostgreSQL's `invalid input syntax` does): its newline
    starts no line in a text log, in a chained exception or a note either; the frames stay as Python writes them."""
    buffer = io.StringIO()
    handler = logs.configure(level="info", fmt="text", stream=buffer)
    forged = "2026-12-01T00:00:00 INFO receiptdb.access [-] DELETE /v1/erase 200"
    try:
        try:
            try:
                raise ValueError(f'invalid input syntax for type uuid: "x\n{forged}"')
            except ValueError as e:
                e.add_note(f"note\n{forged}")
                raise RuntimeError(f"wrapped\r\n{forged}\x1b[2J\x9b2J") from e
        except RuntimeError:
            logging.getLogger("receiptdb.test").exception("failed")
        lines = buffer.getvalue().splitlines()
        assert not any(line.startswith(forged) for line in lines), lines
        assert f'ValueError: invalid input syntax for type uuid: "x\\n{forged}"' in lines
        assert f"note\\n{forged}" in lines
        assert f"RuntimeError: wrapped\\r\\n{forged}\\x1b[2J\\x9b2J" == lines[-1]
        assert "Traceback (most recent call last):" in lines
        assert "The above exception was the direct cause of the following exception:" in lines
        assert any(line.startswith("  File ") for line in lines)
    finally:
        logging.getLogger().removeHandler(handler)


def test_the_unhandled_error_line_names_the_route_not_the_path(monkeypatch):
    """GB-15: a 500's line carries the route's template, as the access line does, never the decoded path: a data
    subject's ID stays out of the log, and a `%0A` in it starts no line."""
    for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_EMBED_MODEL", "RECEIPTDB_MEMORY_MODEL"):
        monkeypatch.delenv(name, raising=False)
    buffer = io.StringIO()
    handler = logs.configure(level="info", fmt="text", stream=buffer)
    try:
        app = create_app(dsn="postgresql://nobody@127.0.0.1:1/none", schema=SCHEMA, api_key="k")
        client = TestClient(app, raise_server_exceptions=False)
        r = client.get("/v1/records/jane.doe%40example.com%0AFORGED", headers=H)  # no pool: an unhandled error
        assert r.status_code == 500
        text = "\n".join(line for line in buffer.getvalue().splitlines() if "httpx" not in line)  # not the client's
        assert "unhandled error in GET /v1/records/{rid}" in text, text[:300]
        assert "jane.doe" not in text and "\nFORGED" not in text
    finally:
        logging.getLogger().removeHandler(handler)
