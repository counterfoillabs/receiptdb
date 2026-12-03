"""The 0.5 milestone gate (2026-10-02): erasure leftovers over a graph that uses everything 0.5 added — the asker as
a subject, memory, the answer cache, parts, a hold that is then released (the erasure completes), a quarantine — in
a plain ledger and a sealed one. Afterwards nothing in any table may contain the person, their content or their
questions in plaintext, and the data subject's certificate names no one else. RECEIPTDB_HUNT=1 to run."""

import importlib.util
import json
import os
from pathlib import Path

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from receiptdb.cache import AnswerCache
from receiptdb.memory import ReceiptMemory
from tests.helpers import tables_containing
from tests.test_memory import ScriptedModel

SCHEMA = "receipt_hunt_gate_leftovers"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"
EMB = HashEmbedder()
NEEDLES = ("dana@example.com", "Dana", "sick leave", "medical", "Dana travels", "hr://dana")


def scenario(led):
    hr = led.put_source("Dana's HR note: sick leave in May", "hr://dana/note", {**L, "subjects": [DANA]})
    contract = led.put_source("Dana's contract", "hr://dana/contract", {**L, "subjects": [DANA]})
    policy = led.put_source("the travel policy", "wiki://policy", L)
    hc = led.derive("chunk", "Dana's sick leave in May", [hr], "split@1")
    cc = led.derive("chunk", "Dana's contract terms", [contract], "split@1")
    pc = led.derive("chunk", "the travel policy text", [policy], "split@1")
    for c in (hc, cc, pc):
        led.embed(c, EMB)
    summary = led.derive("summary", "Dana was on sick leave; travel policy", [hc, pc], "sum@1")
    led.embed(summary, EMB)
    answer = led.record_answer("is Dana on medical leave?", "yes, in May", [summary], "agent@1", asked_by="manager")
    led.approve_answer(answer, "reviewer", "fine")
    mine = led.record_answer("my medical leave?", "May", [pc], "agent@1", asked_by="dana")
    cache = AnswerCache(led, EMB, threshold=0.8)
    cached = cache.store("what does the travel policy say about medical leave", "ask HR", [pc], "agent@1", asked_by="dana")
    cache.lookup("what does the travel policy say about medical leave?", asked_by="manager")
    mem = ReceiptMemory(led, EMB, ScriptedModel(), candidates=5)
    mem.add("Dana travels often. Dana likes tea", user_id="dana")
    ref = led.put_source_ref("dms://dana-file", {**L, "subjects": [DANA]})
    part = led.derive("part", "Dana's file, clause 1", [ref], "version:paragraph@1", meta={"source": "dms://dana-file"})
    led.supersede_parts("dms://dana-file", [part], reason="first version")
    led.quarantine("hr://dana/note", "suspect")
    hold = led.place_hold("Doe v. Acme", uri="hr://dana/contract", reason="litigation")
    return {"hold": hold, "answer": answer, "mine": mine, "cached": cached, "mem": mem}


def check(led, s):
    cert = led.erase(subject=DANA, reason="GDPR #1")
    assert cert.held, "the contract and its chunk should be held"
    asker = led.erase(subject="user:dana", reason="GDPR #1 (as asker)")
    subject = cert.to_dict(for_subject=True)
    assert "manager" not in json.dumps(subject) and "Doe v. Acme" not in json.dumps(subject)
    (done,) = led.release_hold(s["hold"]["id"], "settled")["completed_erasures"]
    assert done["records"]
    left = tables_containing(led, *NEEDLES)
    assert left == {}, left
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM rederive_queue WHERE state = 'pending'").fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND (%s = ANY(subjects) OR 'user:dana' = ANY(subjects))", (DANA,)).fetchone()["n"] == 0
    assert led.conn.execute("SELECT count(*) AS n FROM vectors v JOIN records r ON r.id = v.id WHERE r.status = 'erased'").fetchone()["n"] == 0
    # The asker's and the subject's answers, the cache's hit, and the memories: all erased.
    for rid in (s["mine"], s["cached"]):
        assert led.get(rid)["status"] == "erased"
    assert s["mem"].get_all("dana") == []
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
    check(led, scenario(led))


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
    cert, asker = check(led, scenario(led))
    assert asker.scope["key_destroyed"] is True
    # The erased subjects' keys are gone; the manager's (an asker, so a subject of their answer; not erased) stays.
    live = {r["subject_hash"] for r in led.conn.execute("SELECT subject_hash FROM ee_subject_keys WHERE destroyed_at IS NULL")}
    keyed = lambda s: led.hasher.keyed(s).split(":", 1)[1] if ":" in led.hasher.keyed(s) else led.hasher.keyed(s)  # noqa: E731
    assert not {h for h in live if h.split(":", 1)[-1] in {keyed(DANA), keyed("user:dana")}}, "an erased subject's key is still live"
    assert {h.split(":", 1)[-1] for h in live} == {keyed("user:manager")}, live
