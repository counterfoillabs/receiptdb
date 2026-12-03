"""The 0.7 milestone gate (2026-10-10): erasure leftovers over a graph that uses everything 0.7 added on top of the
0.6 probe's (`test_gate3_leftovers.py`): personal-data detection (M4-16: a subject promoted by the rule at birth, a
candidate promoted by a person, a scan by prefix); a batch source write (M4-08); a Haystack document (M4-19). Afterwards
nothing in any table may contain the person, their content, their questions or the detector's findings in plaintext,
in a plain ledger and a sealed one; while a requirement keeps the answers, only the held records (their verdicts and
vectors) and the deferred erasure's row may still hold them. The candidate rows an erasure doesn't reach keep the
subject as its keyed hash (BT-2): a probe of its own. RECEIPTDB_HUNT=1 to run."""

import importlib.util
import json
import os
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.ledger import Hasher
from tests.helpers import tables_containing
from tests.hunt.test_gate3_leftovers import NEEDLES3, scenario3
from tests.hunt.test_gate_leftovers import DANA, L
from tests.test_pii import detector

SCHEMA = "receipt_hunt_gate4_erase_leftovers"
NEEDLES4 = (*NEEDLES3, "review://dana", "hay://dana", "Dana's haystack", "Dana's batch", "hr://dana/batch")

try:
    from haystack import Document
    from receiptdb.integrations.haystack import ReceiptDocumentStore
except ImportError:
    Document = ReceiptDocumentStore = None


def scenario4(led) -> dict:
    s = scenario3(led)
    # A batch write of two sources about Dana (M4-08).
    ids = led.put_sources([{"uri": "hr://dana/batch1", "text": "Dana's batch note one: sick leave", "labels": {**L, "subjects": [DANA]}},
                           {"uri": "hr://dana/batch2", "text": "Dana's batch note two: medical", "labels": {**L, "subjects": [DANA]}}])
    assert all(isinstance(i, str) for i in ids), ids
    # Written before any detector: a review naming her by email, nobody declares her (M4-16's scan finds it).
    led.put_source("Performance review: contact dana@example.com about her sick leave", "review://dana-2026", L)
    # The rule promotes an address at birth: she is a subject of this one from the start.
    led.scanners = [detector(promote=["EMAIL_ADDRESS"])]
    led.put_source("Payroll query from dana@example.com: medical certificate attached", "hr://dana/payroll", L)
    # Then the detector without the rule: a proposed candidate, promoted by a person.
    led.scanners = [detector()]
    led.put_source("Ticket: dana@example.com asks about sick leave", "tickets://2026/17", L)
    s["scan"] = led.pii_scan(prefix="review://dana")  # the review, by prefix (the prefix names her)
    s["promoted"] = led.promote_candidate(DANA, reason="identified by HR")
    led.scanners = []
    if ReceiptDocumentStore is not None:
        store = ReceiptDocumentStore(led, embedding_model="hash@1",
                                     source_labels={"hay://dana": {**L, "subjects": [DANA]}})
        store.write_documents([Document(content="Dana's haystack note: sick leave", meta={"source": "hay://dana"})])
    return s


def check_deferred4(led, s):
    """`test_gate3_leftovers.check_deferred` with 0.7's needles."""
    cert = led.erase(subject=DANA, reason="GDPR #1")
    assert cert.held, "the contract (held) and the answers (retained) should be held back"
    asker = led.erase(subject="user:dana", reason="GDPR #1 (as asker)")
    subject = cert.to_dict(for_subject=True)
    assert "manager" not in json.dumps(subject) and "Doe v. Acme" not in json.dumps(subject)
    led.release_hold(s["hold"]["id"], "settled")
    left = tables_containing(led, *NEEDLES4)
    assert set(left) <= {"records", "held_erasures", "scan_verdicts", "vectors", "chunks_fts", "records_fts"}, left
    held = {r["id"] for r in led.conn.execute("SELECT id FROM records WHERE status = 'held'")}
    assert held, "the requirement should hold the answers"
    led.retire_retention_requirement(s["req"]["id"], "period ended")
    done = led.complete_deferred_erasures()
    assert done and all(c.committed for c in done)
    left = tables_containing(led, *NEEDLES4)
    assert left == {}, left
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM rederive_queue WHERE state = 'pending'").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND (%s = ANY(subjects) OR 'user:dana' = ANY(subjects))", (DANA,)).fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM vectors v JOIN records r ON r.id = v.id WHERE r.status = 'erased'").fetchone()["n"] == 0
    for rid in (s["mine"], s["cached"]):
        assert led.get(rid)["status"] == "erased"
    assert s["mem"].get_all("dana") == []
    verdicts = led.conn.execute("""SELECT v.reason, v.detail FROM scan_verdicts v JOIN records r ON r.id = v.record_id
                                   WHERE r.status = 'erased'""").fetchall()
    assert verdicts and all("dana" not in json.dumps(dict(v)).lower() for v in verdicts), verdicts
    return cert, asker


def check4(led, s):
    out = led.subject_access(DANA)
    assert out, "nothing held about the subject?"
    cert, asker = check_deferred4(led, s)
    # Every candidate row of hers is gone with its record, or keeps only her keyed hash.
    rows = led.conn.execute("SELECT record_id, subject, status FROM subject_candidates").fetchall()
    assert all(Hasher.is_hashed(r["subject"]) or "dana" not in r["subject"] for r in rows), rows
    return cert, asker


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_nothing_is_left_in_a_plain_ledger(led):
    check4(led, scenario4(led))


def test_nothing_is_left_in_a_sealed_ledger(led, monkeypatch):
    pytest.importorskip("receiptdb_ee")
    conf = Path("ee/tests/conftest.py")
    spec = importlib.util.spec_from_file_location("ee_conftest", conf)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    from receiptdb_ee import crypto
    from receiptdb_ee.license import FEATURES
    monkeypatch.setattr("receiptdb_ee.license.PUBLIC_KEY_B64", mod.PUB)
    monkeypatch.setenv("RECEIPTDB_LICENSE", mod.license_key(FEATURES))
    monkeypatch.setenv("RECEIPTDB_MASTER_KEY", os.environ.get("RECEIPTDB_MASTER_KEY") or __import__("base64").urlsafe_b64encode(b"k" * 32).decode())
    crypto.enable(led)
    cert, asker = check4(led, scenario4(led))
    assert asker.scope["key_destroyed"] is False
    live = {r["subject_hash"] for r in led.conn.execute("SELECT subject_hash FROM ee_subject_keys WHERE destroyed_at IS NULL")}
    keyed = lambda s: led.hasher.keyed(s).split(":", 1)[1] if ":" in led.hasher.keyed(s) else led.hasher.keyed(s)  # noqa: E731
    assert not {h for h in live if h.split(":", 1)[-1] in {keyed(DANA), keyed("user:dana")}}, "an erased subject's key is still live"


def test_candidates_the_erasure_does_not_reach_keep_only_her_hash(led):
    """ADR-0032 point 4 as amended (BT-2): a proposed candidate nobody promoted, and one a person dismissed, aren't
    reached by the erasure; their rows keep the subject as its keyed hash and nothing else about her outside the
    records themselves (which keep their text by design: she wasn't declared there). A second erasure with
    `promote_candidates` closes the proposed gap; the dismissed one stays dismissed."""
    led.scanners = [detector()]
    led.put_source("Minutes: dana@example.com attended", "minutes://2026-05", L)
    led.put_source("CC list: dana@example.com", "cc://2026-05", L)
    led.dismiss_detection("cc://2026-05", subject=DANA, reason="a mailing list, not about the person")
    led.scanners = []
    led.put_source("Dana's HR note", "hr://dana/note", {**L, "subjects": [DANA]})
    cert = led.erase(subject=DANA, reason="GDPR #3")
    assert cert.scope["candidates"]["records_not_reached"] == 1, cert.scope
    # BY-4 (fixed by M4-31): the gap is said downstream: the DSR platforms' message, `verify-erasure`'s `outstanding`,
    # and no 204 while it lasts.
    from receiptdb.dsr import erasure_message
    from receiptdb.verify import verify_erasure
    assert "1 record where a detector found the subject was not reached" in erasure_message(cert.to_dict())
    check = verify_erasure(led.conn, cert.to_dict(), led.hasher, subjects=[DANA])
    assert check.ok and not check.complete and any("detector found the subject" in o for o in check.outstanding), check
    assert led.holds_subject(DANA) and led.unreached_candidates(DANA) == 1
    rows = {(r["record_id"], r["status"]): r["subject"] for r in led.conn.execute(
        "SELECT record_id, subject, status FROM subject_candidates")}
    assert all(Hasher.is_hashed(v) for v in rows.values()), rows
    # Outside those two records' own text, nothing names her.
    left = tables_containing(led, "dana@example.com", "hr://dana", "Dana's HR")
    assert set(left) <= {"records", "chunks_fts", "records_fts"}, left
    hits = led.conn.execute("SELECT uri FROM records WHERE payload ILIKE '%%dana@example.com%%'").fetchall()
    assert {h["uri"] for h in hits} == {"minutes://2026-05", "cc://2026-05"}, hits
    # The detection kept on the dismissed record names her by hash only.
    det = led.conn.execute("SELECT detected FROM records WHERE uri = 'cc://2026-05'").fetchone()["detected"]
    assert "dana" not in json.dumps(det).lower(), det
    # The operator who has looked closes the gap: the proposed one is promoted and erased; the dismissal stands.
    cert2 = led.erase(subject=DANA, reason="GDPR #3 (the gap)", promote_candidates=True)
    assert cert2.scope["candidates"]["promoted"] == 1 and cert2.records, cert2.scope
    left = tables_containing(led, "dana@example.com")
    assert set(left) <= {"records", "chunks_fts", "records_fts"}, left
    hits = led.conn.execute("SELECT uri FROM records WHERE payload ILIKE '%%dana@example.com%%'").fetchall()
    assert {h["uri"] for h in hits} == {"cc://2026-05"}, hits
    rows = [r["subject"] for r in led.conn.execute("SELECT subject FROM subject_candidates")]
    assert all(Hasher.is_hashed(v) for v in rows), rows
    assert not led.holds_subject(DANA), "the dismissed one is a person's decision: nothing outstanding"
    assert verify_erasure(led.conn, cert2.to_dict(), led.hasher, subjects=[DANA]).complete


def sealed(led, monkeypatch):
    pytest.importorskip("receiptdb_ee")
    conf = Path("ee/tests/conftest.py")
    spec = importlib.util.spec_from_file_location("ee_conftest", conf)
    mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    from receiptdb_ee import crypto
    from receiptdb_ee.license import FEATURES
    monkeypatch.setattr("receiptdb_ee.license.PUBLIC_KEY_B64", mod.PUB)
    monkeypatch.setenv("RECEIPTDB_LICENSE", mod.license_key(FEATURES))
    monkeypatch.setenv("RECEIPTDB_MASTER_KEY", os.environ.get("RECEIPTDB_MASTER_KEY") or __import__("base64").urlsafe_b64encode(b"k" * 32).decode())
    crypto.enable(led)


def test_the_gap_closed_after_her_key_was_destroyed_sealed(led, monkeypatch):
    """Sealed: the first erasure destroys her key; the second, with `promote_candidates`, reseals the promoted record
    under her (destroyed) key in the same transaction and shreds it. Afterwards no live key of hers, the records
    erased, nothing of her outside the dismissed record's own text."""
    sealed(led, monkeypatch)
    test_candidates_the_erasure_does_not_reach_keep_only_her_hash(led)
    live = {r["subject_hash"] for r in led.conn.execute("SELECT subject_hash FROM ee_subject_keys WHERE destroyed_at IS NULL")}
    keyed = lambda s: led.hasher.keyed(s).split(":", 1)[1] if ":" in led.hasher.keyed(s) else led.hasher.keyed(s)  # noqa: E731
    assert not {h for h in live if h.split(":", 1)[-1] == keyed(DANA)}, "an erased subject's key is still live"
    rows = led.conn.execute("SELECT subject_hash, destroyed_at IS NOT NULL AS gone FROM ee_subject_keys").fetchall()
    print("KEY ROWS:", [dict(r) for r in rows])
