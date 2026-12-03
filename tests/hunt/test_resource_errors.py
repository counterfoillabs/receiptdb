"""Area 11: how the API reports the database running out of resources. Disk full (53100), out of memory
(53200) and too many connections (53300) are SQLSTATE class 53, raised as psycopg.OperationalError.
The error mapping (server.py:461-474, audit F-25) sends only 08/57P to 503 and the rest to a 500
"the database rejected the request": clients see a permanent error, without Retry-After, for a
condition that clears (an operator frees space, a burst of connections ends)."""

import psycopg
import psycopg.errors
import pytest
from fastapi.testclient import TestClient

import receiptdb.server as server
from receiptdb import Ledger


@pytest.fixture
def api():
    try:
        Ledger.connect(schema="receipt_test_hunt_errors").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(server.create_app(schema="receipt_test_hunt_errors", api_key="k"), raise_server_exceptions=False) as c:
        yield c


@pytest.mark.parametrize("error", [psycopg.errors.DiskFull, psycopg.errors.OutOfMemory, psycopg.errors.TooManyConnections])
def test_running_out_of_resources_is_retryable(api, monkeypatch, error):
    """H-016."""
    def fail(*args, **kwargs):
        raise error("simulated")
    monkeypatch.setattr(Ledger, "put_source", fail)
    r = api.post("/v1/sources", headers={"Authorization": "Bearer k"},
                 json={"uri": "doc://a", "text": "x", "labels": {"trust": "verified", "license": "internal"}})
    assert r.status_code == 503 and "Retry-After" in r.headers, f"{error.__name__}: {r.status_code} {r.text}"
