"""Validity windows: expired content drops out of retrieval, and derivatives expire with their inputs."""

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.labels import LabelError, combine, source_labels

EMB = HashEmbedder()
NOW = datetime.now(timezone.utc)
iso = lambda d: (NOW + timedelta(days=d)).isoformat()  # noqa: E731


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_valid")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_window_algebra():
    a = source_labels({"valid_from": iso(-10), "valid_to": iso(30)}, "a")
    b = source_labels({"valid_to": "2020-01-01"}, "b")
    c = combine({"valid_from": iso(-5)}, [a, source_labels({}, "c")])
    assert c.valid_from == iso(-5) and c.valid_to == iso(30)
    assert combine(None, [a, b]).valid_to == "2020-01-01T00:00:00+00:00"  # earliest end wins
    with pytest.raises(LabelError):
        source_labels({"valid_to": "next tuesday"}, "x")


def test_expired_content_and_derivatives_drop_out(led):
    base = {"trust": "verified", "license": "internal"}
    promo = led.put_source("promo", "wiki://promo", {**base, "valid_to": iso(7)})        # ends in a week
    price = led.put_source("prices", "wiki://prices", {**base, "valid_to": iso(-1)})     # already expired
    policy = led.put_source("policy", "wiki://policy", base)                            # no expiry
    cp = led.derive("chunk", "promo: 20 percent off monitors", [promo], "split@1")
    cx = led.derive("chunk", "monitor price is 300 dollars", [price], "split@1")
    cy = led.derive("chunk", "monitor policy allows one per cycle", [policy], "split@1")
    digest = led.derive("summary", "monitors: promo and policy", [cp, cy], "summarize@1")
    for r in (cp, cx, cy, digest):
        led.embed(r, EMB)
    found = lambda pol=None: {h.record_id for h in led.search("monitor", EMB, pol, k=10)}  # noqa: E731

    assert found() == {cp, cy, digest}                                                   # expired price excluded
    assert found(Policy(include_expired=True)) == {cp, cx, cy, digest}
    assert found(Policy(as_of=NOW - timedelta(days=3))) == {cp, cx, cy, digest}          # history: before prices expired
    assert found(Policy(as_of=NOW + timedelta(days=8))) == {cy}                          # promo and the digest expire together
    assert led.get(digest)["valid_to"].isoformat() == iso(7)
    assert dict(led.expiring(before=iso(14)).by_kind) == {"source": 1, "chunk": 1, "summary": 1, "embedding": 2}

    led.relabel("wiki://policy", {"valid_to": iso(3)}, reason="policy sunsets")        # set an expiry later
    assert led.get(digest)["valid_to"].isoformat() == iso(3)
    assert found(Policy(as_of=NOW + timedelta(days=5))) == {cp}                          # policy and digest ended on day 3
