"""The asker is a data subject of their answers (ADR-0020, roadmap M2-29): erasing a person erases the questions
they asked and the answers they got, with their vectors, and leaves the sources."""

import json

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from receiptdb.cache import AnswerCache
from receiptdb.cli import main
from receiptdb.ledger import asker_subject

EMB = HashEmbedder()
BASE = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_asker")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def policy_chunk(led):
    src = led.put_source("Monitors up to $300.", "wiki://policy", BASE)
    return src, led.derive("chunk", "Monitors up to $300.", [src], "split@1")


def test_the_asker_subject():
    assert asker_subject("dana") == "user:dana"
    assert asker_subject("user:dana") == "user:dana" and asker_subject("person:dana@x.com") == "person:dana@x.com"
    assert asker_subject("user") is None and asker_subject(None) is None and asker_subject("") is None


def test_erasing_the_asker_erases_their_questions_and_answers_and_leaves_the_sources(led):
    src, chunk = policy_chunk(led)
    dana = led.record_answer("can I expense my monitor? I'm on sick leave", "$300", [chunk], "agent@1", asked_by="dana")
    led.embed(dana, EMB)
    eli = led.record_answer("monitor budget?", "$300", [chunk], "agent@1", asked_by="eli")
    anon = led.record_answer("monitor budget?", "$300", [chunk], "agent@1")  # the default asker names no one
    assert led.get(dana)["subjects"] == ["user:dana"] and led.get(anon)["subjects"] == []

    cert = led.erase(subject="user:dana", reason="GDPR #9")
    assert dict(cert.by_kind) == {"answer": 1, "embedding": 1}
    row = led.get(dana)
    assert row["status"] == "erased" and row["payload"] == "" and row["meta"] == {}
    assert led.conn.execute("SELECT count(*) AS n FROM vectors v JOIN edges e ON e.child = v.id "
                            "WHERE e.parent = %s", (dana,)).fetchone()["n"] == 0
    assert {led.get(i)["status"] for i in (src, chunk, eli, anon)} == {"active"}
    # The data subject's certificate names no asker (ADR-0019): it lists her answer, not who asked it.
    subject = cert.to_dict(for_subject=True)
    assert "dana" not in json.dumps(subject) and subject["counts"] == {"answer": 1, "embedding": 1}


def test_a_cache_hit_carries_both_askers(led):
    _, chunk = policy_chunk(led)
    cache = AnswerCache(led, EMB, threshold=0.8)
    cached = cache.store("how much can I expense for a monitor", "$300", [chunk], "agent@1", asked_by="alice")
    hit = cache.lookup("how much can I expense for a monitor?", asked_by="bob")
    assert led.get(cached)["subjects"] == ["user:alice"]
    assert led.get(hit.served_answer_id)["subjects"] == ["user:alice", "user:bob"]  # built on Alice's question
    led.erase(subject="user:alice", reason="GDPR #10")
    assert led.get(hit.served_answer_id)["status"] == "erased"
    assert cache.lookup("how much can I expense for a monitor") is None


def unclaim(led, rid):
    """An answer as 0.4 recorded it: the asker in its metadata, not among its subjects."""
    led.conn.execute("UPDATE records SET subjects = '{}', own_labels = own_labels - 'subjects' WHERE id = %s", (rid,))


def test_claim_askers_leaves_a_held_answer_alone_and_always_finishes(led):
    """A held answer with an erased input is preserved as it was by every label recompute (the 0.5 gate, G-5), so
    claiming its asker could never take: the backfill selected it again and again (found in Fable's review of
    `gate-05-g3-g5`). It leaves held answers alone and pages by ID, so it can't spin."""
    a = led.put_source("Dana's note", "hr://dana", {**BASE, "subjects": ["person:dana"]})
    c = led.put_source("Eli's ticket", "ticket://eli", {**BASE, "subjects": ["person:eli"]})
    ac, cc = (led.derive("chunk", t, [s], "split@1") for t, s in (("note", a), ("ticket", c)))
    ans = led.record_answer("q?", "a", [ac, cc], "agent@1", asked_by="manager")
    led.conn.execute("UPDATE records SET own_labels = own_labels - 'subjects', subjects = array_remove(subjects, 'user:manager') "
                     "WHERE id = %s", (ans,))                             # as 0.4 recorded it; still about Dana and Eli
    led.place_hold("Eli matter", subject="person:eli", reason="litigation")
    led.erase(subject="person:dana", reason="request")                   # ac erased; the answer held (about Eli)
    assert led.get(ans)["status"] == "held"
    assert led.claim_askers(dry_run=True)["answers"] == 0 and led.claim_askers() == {"committed": True, "answers": 0, "records": 0}
    assert "user:manager" not in led.get(ans)["subjects"]


def test_claim_askers_backfills_earlier_answers_and_their_derivatives(led, capsys):
    _, chunk = policy_chunk(led)
    old = led.record_answer("monitor budget?", "$300", [chunk], "agent@1", asked_by="dana")
    emb = led.embed(old, EMB)
    anon = led.record_answer("monitor budget?", "$300", [chunk], "agent@1")
    unclaim(led, old)
    led.conn.execute("UPDATE records SET subjects = '{}' WHERE id = %s", (emb,))
    assert led.erase(subject="user:dana", reason="GDPR #11", dry_run=True).records == []  # unreachable before

    assert led.claim_askers(dry_run=True) == {"committed": False, "answers": 1, "records": None}
    assert main(["--schema", "receipt_test_asker", "answers", "claim-askers"]) in (None, 0)
    assert "claimed 1 answer for their askers; 2 records relabelled" in capsys.readouterr().out
    assert led.get(old)["subjects"] == ["user:dana"] and led.get(emb)["subjects"] == ["user:dana"]
    assert led.get(anon)["subjects"] == [] and led.claim_askers()["answers"] == 0  # once is enough
    assert dict(led.erase(subject="user:dana", reason="GDPR #11").by_kind) == {"answer": 1, "embedding": 1}


def test_erasing_a_user_as_a_subject_hashes_them_as_the_actor_of_their_events(led):
    """Decision 35 (the 0.6 gate, AV-2): a signed-in user's events name them in plaintext (`by`, decision 33), with
    the keyed hash beside it (`by_h`); erasing the user as a data subject (an asker) leaves only that hash, the same
    one, on every event they caused. Staff who are never erased as a subject keep their name."""
    led.actor = led.user_actor("dana")
    src, chunk = policy_chunk(led)
    led.record_answer("my leave?", "May", [chunk], "agent@1", asked_by="dana")
    led.log_denial(403, "GET", "/v1/records/{rid}", "no read scope")
    led.actor = led.user_actor("mgr")
    led.retract_ids([chunk], "outdated")
    led.actor = None
    h = led.hasher.keyed("user:dana")
    dana = led.conn.execute("SELECT id, detail FROM events WHERE detail->>'by' = 'user:dana'").fetchall()
    assert len(dana) >= 4 and {r["detail"]["by_h"] for r in dana} == {h}
    led.erase(subject="user:dana", reason="GDPR #2 (as asker)")
    after = {r["id"]: r["detail"] for r in led.conn.execute("SELECT id, detail FROM events WHERE id = ANY(%s)",
                                                             ([r["id"] for r in dana],))}
    assert {d["by"] for d in after.values()} == {h} and all(d["redacted"] for d in after.values())
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE detail::text LIKE '%%user:dana%%'").fetchone()["n"] == 0
    erase = led.conn.execute("SELECT detail FROM events WHERE op = 'erase'").fetchone()["detail"]
    assert erase["subject_hash"] == h  # the certificate's scope: a SIEM correlates the two
    mgr = led.conn.execute("SELECT detail FROM events WHERE op = 'retract_ids'").fetchone()["detail"]
    assert mgr["by"] == "user:mgr" and mgr["by_h"] == led.hasher.keyed("user:mgr")


def test_a_user_named_by_a_mixed_case_email_is_the_actor_their_erasure_finds(led):
    """Review finding AW-1 (Fable, 2026-10-05): the directory keeps a user's name as the identity provider sent it
    (Entra's userPrincipalNames are mixed case), the server names the actor and the asker by it, and the asker subject
    folds (decision 36): the actor must fold the same way, or the erasure of `user:<email>` matches no event and the
    certificate's `subject_hash` isn't the `by_h` their events carry."""
    name = "Dana.Smith@Contoso.com"
    led.actor = led.user_actor(name)
    assert led.actor == "user:dana.smith@contoso.com"
    src, chunk = policy_chunk(led)
    led.record_answer("my leave?", "May", [chunk], "agent@1", asked_by=name)
    led.log_denial(403, "GET", "/v1/records/{rid}", "no read scope")
    led.actor = None
    answer = led.conn.execute("SELECT subjects FROM records WHERE kind = 'answer'").fetchone()["subjects"]
    assert answer == ["user:dana.smith@contoso.com"]
    cert = led.erase(subject="user:dana.smith@contoso.com", reason="GDPR #2 (as asker)")
    assert dict(cert.by_kind) == {"answer": 1}
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE detail->>'by' ILIKE 'user:dana%%'").fetchone()["n"] == 0
    hashed = {r["detail"]["by"] for r in led.conn.execute("SELECT detail FROM events WHERE detail ? 'redacted' AND detail ? 'by_h'")}
    assert hashed == {cert.scope["subject_hash"]} == {led.hasher.keyed("user:dana.smith@contoso.com")}
