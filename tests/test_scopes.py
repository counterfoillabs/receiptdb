"""Scope checks inside routes whose route scope is lower (audit F-12, F-24): a write key can't undo an
admin's retraction, and only audit or admin can read expired content or replay the past."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests import isolation  # noqa: E402

SCHEMA = "receipt_test_scopes"
EMB = HashEmbedder()
LABELS = {"trust": "verified", "license": "internal"}
USERS = {"Bearer writer": {"read", "write"}, "Bearer admin": {"read", "write", "admin"},
         "Bearer auditor": {"read", "audit"}}


@pytest.fixture
def api():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("Holiday calendar", "wiki://holidays", LABELS)
    chunk = led.derive("chunk", "Holiday calendar", [src], "split@1")
    led.retract_ids([chunk], "wrong split")
    app = create_app(schema=SCHEMA, api_key="break-glass")
    app.state.key_authenticator = lambda request, authorization: SimpleNamespace(
        schema=isolation.scoped(SCHEMA), scopes=frozenset(USERS[authorization]), principals=None, user=None)
    with TestClient(app) as client:
        yield client, led, src, chunk
    led.close()


def as_(who):
    return {"Authorization": f"Bearer {who}"}


def test_restoring_a_retracted_record_needs_admin(api):
    """Audit F-12."""
    client, led, src, chunk = api
    body = {"kind": "chunk", "payload": "Holiday calendar", "inputs": [src], "transform": "split@1", "restore": True}
    assert client.post("/v1/records", json=body, headers=as_("writer")).status_code == 403
    batch = {"items": [{k: v for k, v in body.items() if k != "restore"} | {"restore": True}]}
    assert client.post("/v1/records/batch", json=batch, headers=as_("writer")).status_code == 403
    assert led.get(chunk)["status"] == "retracted"
    assert client.post("/v1/records", json=body, headers=as_("admin")).status_code == 200  # admin may
    assert led.get(chunk)["status"] == "active"


@pytest.mark.parametrize("policy", [{"include_expired": True},
                                    {"as_of": (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()}])
def test_expired_content_and_past_as_of_need_audit_or_admin(api, policy):
    """Audit F-24."""
    client, *_ = api
    search = {"vector": EMB.embed("holiday"), "model": EMB.model, "policy": policy}
    assert client.post("/v1/search", json=search, headers=as_("writer")).status_code == 403
    assert client.post("/v1/search", json=search, headers=as_("auditor")).status_code == 200
    assert client.post("/v1/search", json=search, headers=as_("admin")).status_code == 200
