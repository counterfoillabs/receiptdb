"""Approved answers: served with a badge from the cache, and lapsing for good when a source changes."""

from datetime import timedelta

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, NotFoundError, ReceiptError
from receiptdb.cache import AnswerCache
from tests.helpers import settle

EMB = HashEmbedder()
L = {"trust": "verified", "license": "internal"}
Q = "how much can I expense for a monitor"


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_approvals")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led):
    src = led.put_source("Monitors up to $300.", "wiki://policy", L)
    chunk = led.derive("chunk", "Monitors up to $300.", [src], "split@1")
    cache = AnswerCache(led, EMB, threshold=0.8)
    return cache, cache.store(Q, "$300", [chunk], "agent@1", asked_by="alice")


def test_approved_only_serves_an_approved_answer_with_its_approval(led):
    cache, cached = setup(led)
    assert cache.lookup(Q, approved_only=True) is None          # not approved yet
    assert cache.lookup(Q).approval is None                     # ordinary lookups still hit

    approval = led.approve_answer(cached, "compliance@acme", note="FAQ 12")
    assert approval["approved_by"] == "compliance@acme" and approval["note"] == "FAQ 12"
    hit = cache.lookup(Q + "?", approved_only=True, asked_by="bob")
    assert hit.cached_answer_id == cached and hit.approval == approval
    assert [a["answer_id"] for a in led.approvals()] == [cached]
    assert next(led.audit_answers())["approval"] == approval
    settle(led)
    assert [e["op"] for e in led.events(ops=("approve",))] == ["approve"]


def test_approval_lapses_for_good_when_a_source_changes(led):
    cache, cached = setup(led)
    led.approve_answer(cached, "compliance@acme")
    led.quarantine("wiki://policy", "suspicious edit")
    assert cache.lookup(Q, approved_only=True) is None and led.approval(cached) is None
    (lapsed,) = led.approvals(lapsed=True)
    assert lapsed["answer_id"] == cached and lapsed["lapsed_because"] == "quarantine: suspicious edit"

    led.release("wiki://policy")                                # the answer is active again...
    assert led.get(cached)["status"] == "active"
    assert cache.lookup(Q, approved_only=True) is None          # ...but its approval doesn't come back
    assert cache.lookup(Q).approval is None and led.approvals() == []
    led.approve_answer(cached, "compliance@acme", note="re-reviewed")
    assert cache.lookup(Q, approved_only=True).approval["note"] == "re-reviewed"


def test_approved_only_skips_a_closer_unapproved_answer(led):
    cache, approved = setup(led)
    led.approve_answer(approved, "compliance@acme")
    src = led.put_source("Draft: monitors up to $500.", "wiki://draft", L)
    closer = cache.store(Q + " today", "$500", [led.derive("chunk", "draft", [src], "split@1")], "agent@1")
    assert cache.lookup(Q + " today").cached_answer_id == closer
    assert cache.lookup(Q + " today", approved_only=True).cached_answer_id == approved


def test_revoke_and_validation(led):
    cache, cached = setup(led)
    led.approve_answer(cached, "compliance@acme")
    led.revoke_approval(cached, "compliance@acme", "policy under review")
    assert cache.lookup(Q, approved_only=True) is None and led.approvals() == []
    with pytest.raises(NotFoundError):
        led.revoke_approval(cached, "compliance@acme", "again")
    with pytest.raises(ReceiptError):
        led.approve_answer(led.get(cached)["id"], "")
    src = led.list_records(kind="source")[0]["id"]
    with pytest.raises(ReceiptError):
        led.approve_answer(src, "compliance@acme")
    led.retract("wiki://policy", "withdrawn")
    with pytest.raises(ReceiptError):
        led.approve_answer(cached, "compliance@acme")


def test_approval_lapses_when_a_source_is_relabelled(led):
    """Audit F-16: reclassifying a source changes what an approved answer rests on."""
    cache, cached = setup(led)
    led.approve_answer(cached, "compliance@acme")
    led.relabel("wiki://policy", {"trust": "low"}, "source found unreliable")
    assert led.approval(cached) is None and cache.lookup(Q, approved_only=True) is None
    (lapsed,) = led.approvals(lapsed=True)
    assert lapsed["lapsed_because"] == "a source was relabelled: source found unreliable"


def test_a_relabel_that_only_loosens_keeps_the_approval_and_any_tightening_lapses_it(led):
    """AY-13 changes F-16's rule: an approval lapses when the answer's labels become stricter in any way; a confirmed
    origin, a higher trust or a wider audience leaves what was approved as it was."""
    cache, cached = setup(led)                                     # the source is of unknown provenance (unsaid)
    led.approve_answer(cached, "compliance@acme")
    for labels in ({"unknown_provenance": False}, {"trust": "verified"}, {"license": "public"}, {"readers": ["*"]}):
        led.relabel("wiki://policy", labels, "confirmed")
        assert led.approval(cached) and cache.lookup(Q, approved_only=True), labels
    led.relabel("wiki://policy", {"readers": ["group:hr"]}, "HR only")
    led.relabel("wiki://policy", {"readers": ["group:hr", "group:legal"]}, "and legal")     # wider again: still lapsed
    assert led.approval(cached) is None
    (lapsed,) = led.approvals(lapsed=True)
    assert lapsed["lapsed_because"] == "a source was relabelled: HR only"
    settle(led)
    assert [e["detail"].get("approvals_lapsed") for e in led.events(ops=("relabel",))] == [0, 0, 0, 0, 1, 0]


@pytest.mark.parametrize("labels", [{"unknown_provenance": False, "pii": True},    # one looser, one stricter: stricter
                                    {"subjects": ["person:dana@example.com"]},      # about someone it wasn't
                                    {"egress": ["local"]}])
def test_a_relabel_that_tightens_anything_lapses_the_approval(led, labels):
    _, cached = setup(led)
    led.approve_answer(cached, "compliance@acme")
    led.relabel("wiki://policy", labels, "reclassified")
    assert led.approval(cached) is None


def two_days_pass(led):
    """Every validity window moves two days closer: the same, to the ledger, as two days passing."""
    led.conn.execute("UPDATE records SET valid_to = valid_to - interval '2 days' WHERE valid_to IS NOT NULL")


def test_approval_lapses_for_good_when_a_source_expires(led):
    """Roadmap M2-09: the end of a source's validity ends the approval, like any other change to a source."""
    tomorrow = (led.now() + timedelta(days=1)).isoformat()
    a = led.put_source("Monitors up to $300.", "wiki://policy", {**L, "valid_to": tomorrow})
    b = led.put_source("Ask your manager first.", "wiki://process", L)  # no expiry: the earlier one decides
    cache = AnswerCache(led, EMB, threshold=0.8)
    cached = cache.store(Q, "$300, ask first", [led.derive("chunk", "Monitors up to $300.", [a], "split@1"),
                                                  led.derive("chunk", "Ask your manager first.", [b], "split@1")],
                         "agent@1")
    led.approve_answer(cached, "compliance@acme")
    assert led.approval(cached) and cache.lookup(Q, approved_only=True)  # valid until tomorrow

    two_days_pass(led)
    assert led.approval(cached) is None and led.approvals() == []
    assert cache.lookup(Q, approved_only=True) is None
    (lapsed,) = led.approvals(lapsed=True)
    expired_at = led.get(cached, exact=True)["valid_to"]
    assert lapsed["answer_id"] == cached and lapsed["status"] == "active"
    assert lapsed["lapsed_because"] == "a source's validity ended" and lapsed["lapsed_at"] == expired_at.isoformat()
    with pytest.raises(ReceiptError, match="expired"):  # an expired answer can't be approved again
        led.approve_answer(cached, "compliance@acme")


def test_an_approval_lapsed_by_a_status_change_says_so_not_expiry(led):
    cache, cached = setup(led)
    led.approve_answer(cached, "compliance@acme")
    led.retract("wiki://policy", "withdrawn")
    (lapsed,) = led.approvals(lapsed=True)
    assert lapsed["lapsed_because"] == "withdrawn" and lapsed["status"] == "retracted"


def test_approvals_page_newest_first_by_cursor(led):
    """M7-01: the approvals list pages like the other lists, newest approval first, `after` the last answer seen, so the
    explorer's Approvals screen reaches every one; an ID that isn't an approved answer's gives nothing."""
    src = led.put_source("Monitors up to $300.", "wiki://policy", L)
    chunk = led.derive("chunk", "Monitors up to $300.", [src], "split@1")
    answers = [led.record_answer(f"question {i}", "$300", [chunk], "agent@1", asked_by="alice") for i in range(5)]
    for a in answers:
        led.approve_answer(a, "compliance@acme")
    newest_first = [a["answer_id"] for a in led.approvals()]
    assert sorted(newest_first) == sorted(answers)
    pages, after = [], None
    while True:
        page = [a["answer_id"] for a in led.approvals(limit=2, after=after)]
        if not page:
            break
        pages.append(page)
        after = page[-1]
    assert [len(p) for p in pages] == [2, 2, 1] and sum(pages, []) == newest_first
    assert led.approvals(after=src) == [] and led.approvals(lapsed=True, after=answers[0]) == []


def test_an_approval_note_and_a_revocation_reason_are_checked_like_any_reason(led):
    """GB-2: both are kept in the event log, so one that names someone is refused before anything is written."""
    from receiptdb.ledger import ReasonError

    _, cached = setup(led)
    events = lambda: led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]  # noqa: E731
    before = events()
    with pytest.raises(ReasonError):
        led.approve_answer(cached, "reviewer", note="approved for jane.doe@example.com's claim")
    assert led.approval(cached) is None
    led.approve_answer(cached, "reviewer", note="FAQ 12")
    with pytest.raises(ReasonError):
        led.revoke_approval(cached, "reviewer", "user:jane asked us to withdraw it")
    assert led.approval(cached) is not None and events() == before + 1


def test_an_erased_answers_approval_note_is_redacted_from_the_event_log(led):
    """GB-2: the `approve` event carries `note_h` beside the note, and the erasure of the answer replaces the note
    with it, as it does a reason; another answer's approval keeps its note."""
    rae = "person:rae@example.com"
    src = led.put_source("Rae's claim: a stolen laptop", "claims://rae/1", {**L, "subjects": [rae]})
    answer = led.record_answer("is the claim covered?", "yes", [src], "agent@1")
    _, other = setup(led)
    led.approve_answer(answer, "reviewer", note="covered: the Leith theft, police reference 4471")
    led.approve_answer(other, "reviewer", note="FAQ 12")
    led.erase(subject=rae, reason="GDPR")
    notes = {e["record_id"]: e["detail"] for e in led.conn.execute(
        "SELECT record_id, detail FROM events WHERE op = 'approve'")}
    keyed = led.hasher.keyed("covered: the Leith theft, police reference 4471")
    assert notes[answer]["note"] == notes[answer]["note_h"] == keyed and notes[answer]["redacted"] is True
    assert notes[other]["note"] == "FAQ 12"
    dump = led.conn.execute("SELECT string_agg(e::text, ' ') AS d FROM events e").fetchone()["d"]
    assert "Leith" not in dump
