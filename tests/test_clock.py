"""One clock (roadmap M1-22; issue hunt H-010). Validity windows, the default `as_of`, the expiry report
and the server's "past as_of" check compare against the database's time, the clock every status time is
stamped with, so API replicas whose own clocks are skewed agree on what is valid. Each test skews this
process's clock by five minutes, the way a replica without NTP would be, and checks the database decides."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import psycopg
import pytest

import receiptdb.ledger as ledger_mod
from receiptdb import HashEmbedder, Ledger, Policy

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

import receiptdb.server as server_mod  # noqa: E402
from tests import isolation  # noqa: E402

EMB = HashEmbedder()
SCHEMA = "receipt_test_clock"
LABELS = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def skew(monkeypatch, minutes: int) -> None:
    """This process's clock runs `minutes` ahead of (or, negative, behind) the database's."""
    class Skewed(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz or timezone.utc) + timedelta(minutes=minutes)
    monkeypatch.setattr(ledger_mod, "datetime", Skewed)
    monkeypatch.setattr(server_mod, "datetime", Skewed)


def source(led, text, **window):
    src = led.put_source(text, f"doc://{text.replace(' ', '-')}", {**LABELS, **{k: v.isoformat() for k, v in window.items()}})
    led.embed(led.derive("chunk", text, [src], "split@1"), EMB)
    return src


def test_ledger_now_is_the_databases_clock(led, monkeypatch):
    skew(monkeypatch, 5)
    db = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
    assert abs((led.now() - db).total_seconds()) < 5
    assert abs((led.now() - datetime.now(timezone.utc)).total_seconds()) < 5  # the real clock, not the skewed one


def test_expiry_follows_the_database_clock_not_the_app_servers(led, monkeypatch):
    """H-010. A source that expired a minute ago by the database's clock is not served by a replica whose
    clock runs five minutes slow (which still thinks it valid)."""
    source(led, "the old price list", valid_to=led.now() - timedelta(minutes=1))
    skew(monkeypatch, -5)
    assert led.search("price list", EMB, Policy()) == []


def test_content_not_yet_valid_is_not_served_by_a_fast_replica(led, monkeypatch):
    """A source valid from a minute ahead (by the database) is not served by a replica five minutes fast,
    and one valid since a minute ago is served by a replica five minutes slow."""
    source(led, "next quarter prices", valid_from=led.now() + timedelta(minutes=1))
    source(led, "current prices", valid_from=led.now() - timedelta(minutes=1))
    skew(monkeypatch, 5)
    assert [h.payload for h in led.search("prices", EMB, Policy())] == ["current prices"]
    skew(monkeypatch, -5)
    assert [h.payload for h in led.search("prices", EMB, Policy())] == ["current prices"]


def test_an_explicit_as_of_is_the_databases_time(led):
    """`as_of` is compared with the windows as a database time: a moment before valid_from finds nothing,
    a moment after finds the source, whatever this process's clock says."""
    start = led.now() + timedelta(minutes=1)
    source(led, "next quarter prices", valid_from=start)
    assert led.search("prices", EMB, Policy(as_of=start - timedelta(seconds=1))) == []
    assert [h.payload for h in led.search("prices", EMB, Policy(as_of=start))] == ["next quarter prices"]


def test_the_expiry_report_counts_from_the_database_clock(led, monkeypatch):
    """`expiring(before)` reports what expires between the database's now and `before`: a source expiring
    in two minutes is reported by a replica five minutes fast (whose own clock says it has already expired)."""
    src = source(led, "the price list", valid_to=led.now() + timedelta(minutes=2))
    skew(monkeypatch, 5)
    impact = led.expiring(before=led.now() + timedelta(minutes=10))
    assert src in {rid for rid, _ in impact.records}
    assert led.expiring(before=led.now() + timedelta(minutes=1)).records == []


def test_the_erasure_certificate_is_stamped_by_the_database(led, monkeypatch):
    src = source(led, "erase me")
    skew(monkeypatch, 5)
    cert = led.erase(uri=led.get(src)["uri"], reason="test")
    assert abs((datetime.fromisoformat(cert.erased_at) - led.now()).total_seconds()) < 5


def test_the_past_as_of_check_uses_the_database_clock(led, monkeypatch):
    """A writer key may search as of "now" but not the past (audit F-24). A replica five minutes fast used to
    judge the database's now as five minutes in the past and refuse it; one five minutes slow let a
    four-minute-old as_of through. Both now decide as the search itself does, by the database's clock."""
    source(led, "holiday calendar")
    app = server_mod.create_app(schema=SCHEMA, api_key="break-glass")
    app.state.key_authenticator = lambda request, authorization: SimpleNamespace(
        schema=isolation.scoped(SCHEMA), scopes=frozenset({"read", "write"}), principals=None, user=None)
    headers = {"Authorization": "Bearer writer"}
    with TestClient(app) as client:
        def search(as_of):
            body = {"vector": EMB.embed("holiday"), "model": EMB.model, "policy": {"as_of": as_of.isoformat()}}
            return client.post("/v1/search", json=body, headers=headers).status_code
        skew(monkeypatch, 5)
        assert search(led.now()) == 200
        skew(monkeypatch, -5)
        assert search(led.now() - timedelta(minutes=4)) == 403
        assert search(led.now() - timedelta(days=2)) == 403
