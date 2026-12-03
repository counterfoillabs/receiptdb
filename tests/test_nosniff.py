"""`X-Content-Type-Options: nosniff` on every response (M5-04 piece 4: the first ZAP scan's rule 10021): an answer, a
refusal, an unmatched path, a body over the limit and a preflight; a response that sets its own keeps it. No network:
the test client."""

import pytest
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from fastapi.testclient import TestClient

from receiptdb import Ledger
from receiptdb.server import NoSniff, create_app

SCHEMA = "receipt_test_nosniff"
H = {"Authorization": "Bearer k"}


@pytest.fixture
def client(monkeypatch):
    import psycopg
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_MAX_BODY_BYTES", "1000")
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", "https://app.example.com")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        yield c


def test_every_response_carries_it(client):
    responses = {
        "200": client.get("/v1/status", headers=H),
        "401": client.get("/v1/status"),
        "404": client.get("/no/such/path", headers=H),
        "413": client.post("/v1/sources", headers={**H, "Content-Type": "application/json"}, content=b"x" * 2000),
        "health": client.get("/health"),
        "preflight": client.options("/v1/records", headers={"Origin": "https://app.example.com",
                                                            "Access-Control-Request-Method": "POST"}),
    }
    assert {name: r.status_code for name, r in responses.items()}["413"] == 413
    assert {name: r.headers.get("x-content-type-options") for name, r in responses.items()} == \
        dict.fromkeys(responses, "nosniff")


def test_a_response_that_sets_its_own_keeps_it_once():
    app = FastAPI()

    @app.get("/own")
    def own():
        return PlainTextResponse("x", headers={"X-Content-Type-Options": "nosniff"})

    @app.get("/plain")
    def plain():
        return {"ok": True}
    app.add_middleware(NoSniff)
    with TestClient(app) as c:
        assert c.get("/own").headers.get_list("x-content-type-options") == ["nosniff"]
        assert c.get("/plain").headers.get_list("x-content-type-options") == ["nosniff"]


def test_an_unhandled_error_carries_it(client):
    """FD-6: an exception no handler answers gets Starlette's 500 from outside every middleware; it carries the header
    too, with Starlette's body."""
    def boom():
        raise RuntimeError("planted")
    client.app.add_api_route("/zap-boom", boom)
    with TestClient(client.app, raise_server_exceptions=False) as c:
        r = c.get("/zap-boom", headers=H)
    assert (r.status_code, r.text, r.headers.get("x-content-type-options")) == (500, "Internal Server Error", "nosniff")
