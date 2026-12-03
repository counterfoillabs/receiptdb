"""Legal holds: held content survives erasure and retention until the hold is released."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, NotFoundError, ReceiptError
from receiptdb.ledger import plural
from tests.helpers import settle, table_contents, tables_containing

EMB = HashEmbedder()
ALICE = "person:alice@example.com"
BASE = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_holds")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led):
    t1 = led.put_source("Alice's ticket: laptop broken", "ticket://1", {**BASE, "subjects": [ALICE]})
    hr = led.put_source("Alice's HR note: dispute with manager", "hr://alice", {**BASE, "subjects": [ALICE]})
    c1 = led.derive("chunk", "laptop broken", [t1], "split@1")
    c2 = led.derive("chunk", "dispute with manager", [hr], "split@1")
    for c in (c1, c2):
        led.embed(c, EMB)
    answer = led.record_answer("any disputes?", "yes, with her manager", [c2], "agent@1", asked_by="hr-bot")
    return t1, hr, c1, c2, answer


def status(led, rid):
    return led.get(rid)["status"]


def test_hold_on_a_uri_keeps_it_and_everything_derived_through_a_subject_erasure(led):
    t1, hr, c1, c2, answer = setup(led)
    hold = led.place_hold("Doe v. Acme", uri="hr://alice", reason="litigation hold", placed_by="legal@acme")
    assert hold["records"] == 4 and hold["released_at"] is None  # source, chunk, embedding, answer

    cert = led.erase(subject=ALICE, reason="GDPR Art. 17 request #7")
    assert {rid for rid, _ in cert.records} >= {t1, c1} and status(led, t1) == "erased"
    for rid in (hr, c2, answer):  # kept with their content, out of retrieval (decision 12, ADR-0018)
        assert status(led, rid) == "held" and led.get(rid)["payload"]
    kept = {h["id"]: h for h in cert.held}
    assert set(kept) >= {hr, c2, answer}
    assert kept[answer]["kind"] == "answer" and kept[answer]["holds"] == [
        {"id": hold["id"], "matter": "Doe v. Acme", "reason": "litigation hold"}]
    assert cert.to_dict()["held"] == cert.held
    settle(led)
    event = led.events(ops=("erase",))[-1]["detail"]
    assert event["held"] == len(cert.held) and event["holds"] == [hold["id"]]

    # Released: the erasure it held back completes by itself, in the same transaction.
    released = led.release_hold(hold["id"], "case settled")
    assert released["released_at"] and released["records"] == 0
    (done,) = released["completed_erasures"]
    assert {r["id"] for r in done["records"]} >= {hr, c2, answer} and done["reason"] == "GDPR Art. 17 request #7"
    assert done["scope"]["after_hold"] == hold["id"] and not done["held"]
    assert status(led, hr) == "erased"
    from receiptdb.verify import verify_erasure  # the completed erasure passes the independent check (M2-03)
    assert verify_erasure(led.conn, done, led.hasher, subjects=[ALICE]).ok
    assert not led.erase(subject=ALICE, reason="GDPR Art. 17 request #7").records  # nothing left to erase
    # The released hold names the erased URI only by its hash.
    assert led.hold(hold["id"])["uri"].startswith("sha256:")


def test_hold_on_a_subject_blocks_erasure_by_uri_and_retention(led):
    t1, hr, c1, c2, answer = setup(led)
    other = led.put_source("Bob's ticket", "ticket://2", BASE)
    bob_answer = led.record_answer("bob?", "vpn", [led.derive("chunk", "vpn", [other], "split@1")], "agent@1")
    hold = led.place_hold("Audit 2026", subject=ALICE, reason="regulator inquiry")

    cert = led.erase(uri="ticket://1", reason="cleanup")
    assert not cert.records and {h["id"] for h in cert.held} >= {t1, c1}

    led.conn.execute("UPDATE records SET created_at = now() - interval '400 days' WHERE kind = 'answer'")
    kept = led.apply_retention("answer", 365)
    assert [rid for rid, _ in kept.records] == [bob_answer] and [h["id"] for h in kept.held] == [answer]
    assert status(led, answer) == "held" and status(led, bob_answer) == "erased"

    # A released subject hold keeps only the subject's hash.
    assert led.release_hold(hold["id"], "closed")["subject"].startswith("sha256:")


def test_a_uri_hold_covers_versions_ingested_later(led):
    hold = led.place_hold("Doe v. Acme", uri="doc://policy", reason="hold")
    assert hold["records"] == 0
    v1 = led.put_source("policy v1", "doc://policy", BASE)
    v2 = led.put_source("policy v2", "doc://policy", BASE)
    cert = led.erase(uri="doc://policy", reason="retire")
    assert not cert.records and {h["id"] for h in cert.held} == {v1, v2}
    assert led.hold(hold["id"])["records"] == 2


def test_dry_run_shows_what_a_hold_keeps(led):
    t1, hr, *_ = setup(led)
    led.place_hold("Doe v. Acme", uri="hr://alice", reason="hold")
    before = table_contents(led)
    dry = led.erase(subject=ALICE, reason="check", dry_run=True)
    assert hr in {h["id"] for h in dry.held} and t1 in {rid for rid, _ in dry.records}
    assert table_contents(led) == before


def test_listing_and_validation(led):
    a = led.place_hold("M1", uri="u://1", reason="r")
    b = led.place_hold("M2", subject=ALICE, reason="r")
    assert [h["id"] for h in led.holds()] == [b["id"], a["id"]]
    assert [h["id"] for h in led.holds(matter="M1")] == [a["id"]]
    led.release_hold(a["id"], "done")
    assert [h["id"] for h in led.holds()] == [b["id"]]
    assert len(led.holds(include_released=True)) == 2
    with pytest.raises(ReceiptError):
        led.release_hold(a["id"], "again")
    with pytest.raises(NotFoundError):
        led.release_hold("hold_missing", "x")
    with pytest.raises(ReceiptError):
        led.place_hold("M", uri="u", subject=ALICE, reason="r")
    with pytest.raises(ReceiptError):
        led.place_hold("M", uri="u", reason="")
    settle(led)
    events = [e["op"] for e in led.events(ops=("hold", "hold_release"))]
    assert events == ["hold", "hold", "hold_release"]
    # The event log never holds a subject in plaintext.
    assert ALICE not in str(led.events(ops=("hold",)))


def test_erasing_a_uri_again_after_the_hold_removes_what_it_kept(led):
    """Audit F-3: the first erasure hashes the source's URI, so a second erase(uri=...) must also find
    the held derivatives through their origins."""
    letter = led.put_source("Severance letter for Dana: 3 months' pay", "hr://letters/dana", BASE)
    notes = led.put_source("Case notes: dispute over notice period", "hr://cases/dana", BASE)
    summary = led.derive("summary", "Dana leaves with 3 months' pay; notice disputed", [letter, notes], "summarize@1")
    hold = led.place_hold("Dana v. Acme", uri="hr://cases/dana", reason="litigation")

    first = led.erase(uri="hr://letters/dana", reason="retention expired")
    assert {r for r, _ in first.records} == {letter} and [h["id"] for h in first.held] == [summary]

    assert status(led, summary) == "held"
    (done,) = led.release_hold(hold["id"], "settled")["completed_erasures"]   # the held-back erasure completes
    assert [r["id"] for r in done["records"]] == [summary] and done["reason"] == "retention expired"
    assert not led.erase(uri="hr://letters/dana", reason="retention expired").records  # nothing left
    assert status(led, summary) == "erased" and status(led, notes) == "active"
    assert tables_containing(led, "Severance letter", "3 months' pay") == {}  # anywhere in the schema


def test_a_held_record_leaves_retrieval_and_cant_be_brought_back(led):
    """Decision 12 (ADR-0018, P-1): what a hold keeps through an erasure is preserved, not processed: no search,
    no derivation from it, no restore by deriving it again; its content readable to audit and admin only."""
    from receiptdb import InactiveRecordError, Policy, TaintedInputError
    t1, hr, c1, c2, answer = setup(led)
    led.place_hold("Doe v. Acme", uri="hr://alice", reason="litigation hold")
    led.erase(subject=ALICE, reason="request #7")
    assert not [h for h in led.search("dispute with manager", EMB, Policy(bypass_acl=True), k=10)]
    assert led.get(c2, Policy(bypass_acl=True))["payload"] != "dispute with manager"       # receipt only
    assert led.get(c2, Policy(bypass_acl=True, include_withdrawn=True))["payload"] == "dispute with manager"
    with pytest.raises(TaintedInputError):
        led.derive("summary", "a dispute", [c2], "summarize@1")
    # A record held while its own input stays active: deriving it again, even with restore, doesn't bring it back.
    shared = led.put_source("the team roster", "wiki://roster", BASE)
    note = led.derive("chunk", "Alice joined in May", [shared], "split@1", labels={"subjects": [ALICE]})
    led.place_hold("Audit 2026", subject=ALICE, reason="regulator")
    led.erase(subject=ALICE, reason="request #8")
    assert status(led, note) == "held" and status(led, shared) == "active"
    with pytest.raises(InactiveRecordError, match="held"):
        led.derive("chunk", "Alice joined in May", [shared], "split@1", labels={"subjects": [ALICE]}, restore=True)


def test_holding_a_record_ends_its_pending_rederivation(led):
    """A derived record queued for rebuilding (an input of it was retracted) and then held: nothing is ever rebuilt
    from it, so the queue item is skipped, as erasing it would skip it (M2-26's review)."""
    a = led.put_source("Alice's review", "hr://alice-review", {**BASE, "subjects": [ALICE]})
    b = led.put_source("the review template", "wiki://template", BASE)
    summary = led.derive("summary", "Alice's review, on the template", [a, b], "summarize@1")
    led.retract("wiki://template", "replaced")                     # the summary waits to be rebuilt from what remains
    state = lambda: led.conn.execute("SELECT state, error FROM rederive_queue WHERE record_id = %s", (summary,)).fetchone()  # noqa: E731
    assert state()["state"] == "pending"
    led.place_hold("Doe v. Acme", uri="hr://alice-review", reason="litigation")
    led.erase(subject=ALICE, reason="request #9")
    assert status(led, summary) == "held" and state() == {"state": "skipped", "error": "held"}


def test_a_held_record_with_an_erased_input_follows_its_live_parents_on_a_relabel(led):
    """0.5 gate, G-5 and G-7: a relabel of another ancestor combined the erased input's tombstone labels into the held
    record, closing its access to the audit scope and hashing its subjects (G-5); the first fix froze it instead, which
    left it looser than its live parent once that was restricted (G-7). It takes the live parent's tightening and
    keeps everything it had, and nothing from the tombstone."""
    a = led.put_source("Dana's note", "hr://dana", {**BASE, "subjects": [ALICE]})
    c = led.put_source("Eli's ticket", "ticket://eli", {**BASE, "subjects": ["person:eli"]})
    b = led.put_source("the policy", "wiki://policy", BASE)
    ac, cc, bc = (led.derive("chunk", t, [s], "split@1") for t, s in (("note", a), ("ticket", c), ("policy", b)))
    summary = led.derive("summary", "all three", [ac, cc, bc], "sum@1")
    led.place_hold("Eli matter", subject="person:eli", reason="litigation")
    led.erase(subject=ALICE, reason="request")
    row = lambda: led.conn.execute("SELECT status, acl, subjects FROM records WHERE id = %s", (summary,)).fetchone()  # noqa: E731
    before = row()
    assert before["status"] == "held"
    led.relabel("wiki://policy", {"readers": ["group:x"]}, "restricted")
    after = row()
    assert after["status"] == "held" and led.get(bc)["acl"] == [["group:x"]]   # the live chunk was relabelled
    assert ["group:x"] in after["acl"] and ["receiptdb:erased"] not in after["acl"]   # tightened, not closed (G-5, G-7)
    assert set(after["subjects"]) == set(before["subjects"])                  # no hash from the tombstone


def test_a_record_two_holds_keep_waits_for_both(led):
    t1, hr, c1, c2, answer = setup(led)
    by_uri = led.place_hold("Doe v. Acme", uri="hr://alice", reason="litigation")
    by_subject = led.place_hold("Audit 2026", subject=ALICE, reason="regulator")
    led.erase(uri="hr://alice", reason="cleanup")
    assert status(led, hr) == "held"
    assert led.release_hold(by_uri["id"], "settled")["completed_erasures"] == []        # the other still keeps it
    assert status(led, hr) == "held"
    (done,) = led.release_hold(by_subject["id"], "closed")["completed_erasures"]
    assert hr in {r["id"] for r in done["records"]} and status(led, hr) == "erased"


def test_a_held_erasure_whose_record_another_erasure_erased_is_owed_until_its_own_completion(led):
    """M5-25 (decision 87 (b)): a subject's row on a record erased meanwhile (by another subject's erasure, or a batch
    run cut between two commits) is the record of their key still owed: the checker reports it as outstanding, not as
    a problem; another subject's erasure leaves it; the subject's own completion runs, removes it and destroys the key.
    (M3-28's leftovers came from a 0.4 replica, which 1.0 owes nothing: decision 27.)"""
    from receiptdb.verify import verify_erasure
    t1, hr, c1, c2, answer = setup(led)
    hold = led.place_hold("Doe v. Acme", uri="hr://alice", reason="litigation")
    led.erase(subject=ALICE, reason="request")
    left = led.conn.execute("SELECT record_id, reason, subject, scope FROM held_erasures").fetchall()
    assert left and {r["subject"] for r in left} == {ALICE}
    (done,) = led.release_hold(hold["id"], "settled")["completed_erasures"]
    with led.conn.cursor() as cur:  # the rows as a completion still to run leaves them: the records erased already
        cur.executemany("INSERT INTO held_erasures (record_id, reason, subject, scope) VALUES (%s, %s, %s, %s)",
                        [(r["record_id"], r["reason"], r["subject"], psycopg.types.json.Jsonb(r["scope"])) for r in left])
    check = verify_erasure(led.conn, done, led.hasher, subjects=[ALICE])
    assert check.ok and len(check.outstanding) == 1 and check.outstanding[0].startswith(f"held_erasures: {plural(len(left), 'row')} a held-back")
    led.put_source("Bob's ticket", "ticket://bob", {**BASE, "subjects": ["person:bob"]})
    led.erase(subject="person:bob", reason="request")  # another subject's erasure: Alice's rows stay
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == len(left)
    (owed,) = led.complete_deferred_erasures()  # her own completion
    assert {r[0] for r in owed.records} == {r["record_id"] for r in left}  # listed, though erased before it
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0
    check = verify_erasure(led.conn, owed.to_dict(), led.hasher, subjects=[ALICE])
    assert check.ok and not check.outstanding


def test_the_hold_routes_over_the_api(led):
    """The four hold routes through the API (M6-23, FC-4): a Community run checks each stable response against its
    model (tests/contract.py), not only the Enterprise tests' fixture."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app

    setup(led)
    h = {"Authorization": "Bearer k"}
    with TestClient(create_app(schema="receipt_test_holds", api_key="k")) as api:
        hold = api.post("/v1/holds", headers=h, json={"matter": "M1", "uri": "hr://alice", "reason": "litigation"}).json()
        assert hold["records"] >= 1 and hold["released_at"] is None
        assert api.get(f"/v1/holds/{hold['id']}", headers=h).json()["id"] == hold["id"]
        assert [x["id"] for x in api.get("/v1/holds", headers=h).json()["holds"]] == [hold["id"]]
        released = api.post(f"/v1/holds/{hold['id']}/release", headers=h, json={"reason": "settled"}).json()
        assert released["released_at"] is not None and released["completed_erasures"] == []
