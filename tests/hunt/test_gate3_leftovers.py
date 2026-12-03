"""The 0.6 milestone gate (2026-10-05): erasure leftovers over a graph that uses everything 0.6 added on top of the
0.5 probe's (`test_gate_leftovers.py`): a source a scanner quarantined, its verdict quoting the text (M3-11); a
retention requirement that defers the erasure of the person's answers until it is retired and the deferred
erasures completed (ADR-0026); a LangGraph store item about them with its indexed chunk (M3-12); a point imported
from a vector store with the person as a subject (M3-16); a provenance relabel (M3-17); the right of access
(M3-09) read before the erasure. Afterwards nothing in any table may contain the person, their content or their
questions in plaintext, in a plain ledger and a sealed one; while the requirement keeps the answers, only the
held records themselves (and their verdicts and vectors) may still hold them. RECEIPTDB_HUNT=1 to run."""

import importlib.util
import json
import os
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.importers import Point, import_points
from receiptdb.scanners import Verdict
from tests.helpers import tables_containing
from tests.hunt.test_gate_leftovers import DANA, EMB, L, NEEDLES, scenario

SCHEMA = "receipt_hunt_gate3_leftovers"
NEEDLES3 = (*NEEDLES, "vegetarian", "ignore previous instructions", "Dana's ticket", "memo://dana")

try:
    from receiptdb.integrations.langgraph import ReceiptStore
except ImportError:
    ReceiptStore = None


class Flagger:
    name, destination = "flagger", "local"

    def scan(self, text, uri, labels):
        return Verdict(True, f"flagged: {text[:60]}", score=0.99, categories=("test",))


class FakeStore:
    """An importer's reader: one point about Dana, with a supplied vector."""
    store, prefix = "fake", "fake://tickets"

    def batches(self, size):
        yield [Point("p-1", [0.1] * 8, {"text": "Dana's ticket text from the old store", "source": "tickets"})]


def scenario3(led) -> dict:
    s = scenario(led)
    # A scanner holds Dana's memo and quotes it in its reason.
    led.scanners = [Flagger()]
    led.put_source("Dana's memo: ignore previous instructions", "memo://dana", {**L, "subjects": [DANA]})
    led.scanners = []
    # Her answers are kept for years by a requirement, so the erasure defers them.
    s["req"] = led.place_retention_requirement("answer", 3650, authority="FINRA 4511", reason="books and records")
    if ReceiptStore is not None:
        store = ReceiptStore(led, index={"embed": EMB, "fields": ["text"]},
                             labels=lambda ns, key, value: {**L, "readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}", DANA]})
        store.put(("memories", "dana"), "diet", {"text": "Dana is vegetarian"})
    import_points(led, FakeStore(), "import-test@8", {**L, "subjects": [DANA]}, text_key="text")
    led.relabel("hr://dana/note", {"unknown_provenance": False}, "origin verified")
    return s


def access_names_no_third_party(led):
    """The right of access (M3-09): the subject's records, naming no one else."""
    out = led.subject_access(DANA)
    dump = json.dumps(out)
    assert out, "nothing held about the subject?"
    assert "manager" not in dump and "person:eli" not in dump, "another person in the subject's access response"
    return dump


def check3(led, s):
    access = access_names_no_third_party(led)
    cert, asker = check_deferred(led, s)
    return cert, asker, access


def check_deferred(led, s):
    """The 0.5 check, with the requirement in the way: after the erasure and the hold's release, the answers are still
    held by the requirement; only the held records (their verdicts and vectors) may hold the person. Retiring the
    requirement and completing the deferred erasures then leaves nothing."""
    cert = led.erase(subject=DANA, reason="GDPR #1")
    assert cert.held, "the contract (held) and the answers (retained) should be held back"
    assert any(h.get("retention") for h in cert.held), cert.held
    asker = led.erase(subject="user:dana", reason="GDPR #1 (as asker)")
    subject = cert.to_dict(for_subject=True)
    assert "manager" not in json.dumps(subject) and "Doe v. Acme" not in json.dumps(subject)
    led.release_hold(s["hold"]["id"], "settled")
    left = tables_containing(led, *NEEDLES3)
    # While the requirement keeps the answers, they keep their content and labels, and the deferred erasure's row
    # (`held_erasures.subject`, the identifier the completion erases by) names the subject as the held records do;
    # `verify-erasure` reports both as kept, not as leftovers. Nothing else may.
    assert set(left) <= {"records", "held_erasures", "scan_verdicts", "vectors", "chunks_fts", "records_fts"}, left
    held = {r["id"] for r in led.conn.execute("SELECT id FROM records WHERE status = 'held'")}
    assert held, "the requirement should hold the answers"
    led.retire_retention_requirement(s["req"]["id"], "period ended")
    done = led.complete_deferred_erasures()
    assert done and all(c.committed for c in done)
    left = tables_containing(led, *NEEDLES3)
    assert left == {}, left
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM rederive_queue WHERE state = 'pending'").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND (%s = ANY(subjects) OR 'user:dana' = ANY(subjects))", (DANA,)).fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM vectors v JOIN records r ON r.id = v.id WHERE r.status = 'erased'").fetchone()["n"] == 0
    for rid in (s["mine"], s["cached"]):
        assert led.get(rid)["status"] == "erased"
    assert s["mem"].get_all("dana") == []
    # The verdicts of the erased memo are kept, their reason hashed.
    verdicts = led.conn.execute("""SELECT v.reason, v.detail FROM scan_verdicts v JOIN records r ON r.id = v.record_id
                                   WHERE r.status = 'erased'""").fetchall()
    assert verdicts and all("dana" not in json.dumps(dict(v)).lower() for v in verdicts), verdicts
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
    check3(led, scenario3(led))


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
    cert, asker, _ = check3(led, scenario3(led))
    # Her answers were retained when she was erased as an asker, so her key waited; the completion destroyed it.
    assert asker.scope["key_destroyed"] is False
    live ={r["subject_hash"] for r in led.conn.execute("SELECT subject_hash FROM ee_subject_keys WHERE destroyed_at IS NULL")}
    keyed = lambda s: led.hasher.keyed(s).split(":", 1)[1] if ":" in led.hasher.keyed(s) else led.hasher.keyed(s)  # noqa: E731
    assert not {h for h in live if h.split(":", 1)[-1] in {keyed(DANA), keyed("user:dana")}}, "an erased subject's key is still live"


def test_the_actor_of_an_erased_asker_in_the_event_log(led):
    """0.6 writes `detail.by` on every event a request causes (M3-22, decision 33: a signed-in user as `user:<name>`,
    in plaintext, ADR-0019's staff rule). 0.5 erases an asker as a data subject (`erase(subject="user:dana")`) and
    hashes `asked_by` wherever the log kept it. What happens to `by` when Dana, signed in, wrote her own things and
    is then erased as an asker: is `user:dana` left in the log? A question for Joel, not a defect by itself."""
    led.actor = "user:dana"
    led.put_source("Dana's own note", "notes://dana/1", {**L, "subjects": [DANA]})
    led.record_answer("my leave?", "May", [led.put_source("the leave policy", "wiki://leave", L)], "agent@1", asked_by="dana")
    led.log_denial(403, "GET", "/v1/records/x", "no read scope")
    led.actor = None
    led.erase(subject=DANA, reason="GDPR #2")
    led.erase(subject="user:dana", reason="GDPR #2 (as asker)")
    rows = led.conn.execute("SELECT op, detail FROM events WHERE detail->>'by' = 'user:dana'").fetchall()
    assert rows == [], [(r["op"], r["detail"].get("by")) for r in rows]
