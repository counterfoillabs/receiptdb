"""What the audit log and certificates may contain (ADR-0019, roadmap M2-28): a reason may not name anyone,
and the data subject's certificate names no one else."""

import hashlib
import json

import psycopg
import pytest
from fastapi.testclient import TestClient

from receiptdb import Ledger, ReasonError
from receiptdb.server import create_app
from tests.helpers import table_contents

BASE = {"trust": "verified", "license": "internal"}
PERSONAL = ["asked by alice@example.com", "about person:alice", "for user:bob", "Ticket from <Rae.Smith@corp.co.uk>"]
PLAIN = ["GDPR Art. 17 request #42", "user requested erasure", "the user: asked twice", "a@b", "moved to HR system"]


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_log_certs")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def operations(led, reason):
    """Every operation that takes a reason, each against something it would change."""
    hold = led.place_hold("Doe v. Acme", uri="kb://held", reason="litigation")["id"]
    return [
        lambda: led.retract("kb://a", reason),
        lambda: led.quarantine("kb://a", reason),
        lambda: led.supersede("kb://a", "nope", reason),
        lambda: led.relabel("kb://a", {"pii": True}, reason),
        lambda: led.erase(uri="kb://a", reason=reason),
        lambda: led.erase(subject="person:carol", reason=reason),
        lambda: led.apply_retention("answer", 0, reason),
        lambda: led.place_hold("Roe v. Acme", uri="kb://a", reason=reason),
        lambda: led.release_hold(hold, reason),
        lambda: led.mark_stale("split@1", reason),
    ]


@pytest.mark.parametrize("reason", PERSONAL)
def test_a_reason_naming_someone_is_refused_and_nothing_changes(led, reason):
    src = led.put_source("policy text", "kb://a", BASE)
    led.derive("chunk", "policy text", [src], "split@1")
    for op in operations(led, reason):
        before = table_contents(led)
        with pytest.raises(ReasonError, match="may not name anyone"):
            op()
        assert table_contents(led) == before


def test_a_long_reason_is_checked_in_linear_time():
    """A long run of characters with no `@` was tried from every position (17 s for 100,000 characters, found by the
    API fuzz test on 2026-10-29): the check is linear, and still finds an address at the end of one."""
    import time

    from receiptdb.ledger import _check_reason
    started = time.perf_counter()
    _check_reason("a" * 1_000_000)
    with pytest.raises(ReasonError):
        _check_reason("a" * 1_000_000 + " alice@example.com")
    with pytest.raises(ReasonError):
        _check_reason("x" * 1_000_000 + "@example.com")
    assert time.perf_counter() - started < 1.0


@pytest.mark.parametrize("reason", PLAIN)
def test_an_ordinary_reason_is_accepted(led, reason):
    led.put_source("policy text", "kb://a", BASE)
    assert led.retract("kb://a", reason).records


def test_the_check_can_be_turned_off(led, monkeypatch):
    led.put_source("policy text", "kb://a", BASE)
    monkeypatch.setenv("RECEIPTDB_REASON_CHECK", "off")
    assert led.retract("kb://a", "asked by alice@example.com").records


def _digest_ok(doc: dict) -> bool:
    body = {k: v for k, v in doc.items() if k not in ("digest", "signature", "subject_certificate")}
    return doc["digest"] == hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def test_the_subject_certificate_names_no_one_else(led):
    src = led.put_source("Rae's leave request", "hr://rae-leave", {**BASE, "subjects": ["person:rae"]})
    chunk = led.derive("chunk", "Rae's leave request", [src], "split@1")
    led.record_answer("who is on leave?", "Rae", [chunk], "agent@1", asked_by="manager@corp.example")
    led.record_answer("leave this week?", "Rae", [chunk], "agent@1", asked_by="hr-bot")
    kept = led.put_source("Rae's contract", "hr://rae-contract", {**BASE, "subjects": ["person:rae"]})
    led.place_hold("Doe v. Acme", uri="hr://rae-contract", reason="litigation")

    cert = led.erase(uri="hr://rae-leave", reason="GDPR #7")
    operator, subject = cert.to_dict(), cert.to_dict(for_subject=True)
    assert {a["asked_by"] for a in operator["answers"]} == {"manager@corp.example", "hr-bot"}
    assert operator["scope"]["uri"] == "hr://rae-leave"
    # The subject's form: the answers' count and dates, the URI's hash, the holds' IDs; no asker, URI or matter.
    text = json.dumps(subject)
    for named in ("manager@corp.example", "hr-bot", "hr://rae-leave", "Doe v. Acme", "litigation"):
        assert named not in text
    assert subject["for_subject"] and subject["answers"]["count"] == 2 and len(subject["answers"]["answered_at"]) == 2
    assert subject["scope"]["uri_hash"] == cert.uri_hash and cert.uri_hash.startswith("sha256:")
    assert subject["counts"] == operator["counts"] and subject["records"] == operator["records"]
    assert _digest_ok(operator) and _digest_ok(subject) and subject["digest"] != operator["digest"]
    # The erase event logged the same hash: the subject's certificate can be matched to the log.
    event = led.conn.execute("SELECT detail FROM events WHERE op = 'erase' ORDER BY id DESC LIMIT 1").fetchone()
    assert event["detail"]["uri"] == cert.uri_hash

    held = led.erase(subject="person:rae", reason="GDPR #8").to_dict(for_subject=True)
    assert [h["id"] for h in held["held"]] == [kept] and held["held"][0]["holds"][0].startswith("hold")
    assert "Doe v. Acme" not in json.dumps(held) and "uri_hash" not in held["scope"]


def test_the_server_returns_both_forms_and_refuses_a_personal_reason(led):
    with TestClient(create_app(schema="receipt_test_log_certs")) as c:
        c.post("/v1/sources", json={"uri": "t://1", "text": "alice ticket", "labels": {"subjects": ["person:alice"]}})
        r = c.post("/v1/erase", json={"subject": "person:alice", "reason": "asked by alice@example.com"})
        assert r.status_code == 422 and r.json()["error"] == "ReasonError"
        cert = c.post("/v1/erase", json={"subject": "person:alice", "reason": "GDPR #42"}).json()
    assert cert["counts"] == {"source": 1} and "for_subject" not in cert
    assert cert["subject_certificate"]["for_subject"] and cert["subject_certificate"]["counts"] == {"source": 1}


def test_the_sentence_and_query_scans_are_linear():
    """Fable's read of the reason check's fix (2026-10-29): the grounding check's sentence splitter took 50 s on an
    answer of 100,000 dots, and the log's query cut 4.6 s on 100,000 characters of `http://`. Both are linear, with
    the spans and cuts they had."""
    import time

    from receiptdb.grounding import sentences
    from receiptdb.logs import cut_query
    started = time.perf_counter()
    assert sentences("." * 1_000_000 + "a") == [(0, 1_000_001)]
    assert cut_query("http://" * 150_000) == "http://" * 150_000
    assert cut_query("see https://h/p?sig=s and url=http://x/y?k=v.") == "see https://h/p?… and url=http://x/y?…"
    assert sentences("It is 3.5 days. Next!\nLast") == [(0, 15), (16, 21), (22, 26)]
    from receiptdb.scanners import Heuristics  # the same class in the injection screen (19 s on "<" and 50,000 spaces)
    assert Heuristics().scan("<" + " " * 1_000_000, "u://x", {}).flagged is False
    assert Heuristics().scan("hi < system >", "u://x", {}).flagged is True
    assert time.perf_counter() - started < 1.0
