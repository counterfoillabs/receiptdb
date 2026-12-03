"""Candidates, dismissal and promotion at scale (roadmap M4-31, the 0.7 gate's BY-4, BY-5, BZ-10, BZ-23, BZ-24, BZ-26):
the records a detector linked to a subject that an erasure didn't reach, said downstream; a detector's subjects only in
the form erasure acts on; a dismissal by prefix or everywhere and a promotion in committed batches; a rescan under the
lists in force now, which are read again when their files change; the backlog of proposals in `/v1/status` and the
metrics. The scenario list is M4-31's backlog entry."""

import json
import logging

import psycopg
import pytest

from receiptdb import Ledger, metrics, pii
from receiptdb.cli import main
from receiptdb.dsr import erasure_message
from receiptdb.labels import LabelError
from receiptdb.ledger import NotFoundError, ReceiptError
from receiptdb.scanners import Candidate, Verdict
from receiptdb.verify import verify_erasure
from tests.test_detector_chain import Ner
from tests.test_pii import EMAIL, candidates, detector, events

L = {"trust": "verified", "license": "internal"}
BOB = "person:bob.smith@example.com"
ROLE = "Write to legal@firm.example about it."
LEGAL = "person:legal@firm.example"
SCHEMA = "receipt_test_candidates_scale"


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    ledger.scanners = [detector()]
    yield ledger
    ledger.close()


def detected(led, rid) -> dict:
    return led.conn.execute("SELECT detected FROM records WHERE id = %s", (rid,)).fetchone()["detected"] or {}


# ------------------------------------------------------------------ BY-4: the gap said downstream


def test_the_erasure_message_names_the_unreached_candidates(led):
    led.put_source(EMAIL, "mail://1", L)
    led.scanners = []
    led.put_source("Bob's HR note", "hr://bob", {**L, "subjects": [BOB]})
    cert = led.erase(subject=BOB, reason="DSR-1")
    message = erasure_message(cert.to_dict())
    assert "1 record erased" in message and "1 record where a detector found the subject was not reached" in message
    assert "receipt pii candidates --subject" in message
    led.erase(subject=BOB, reason="DSR-1", promote_candidates=True)  # the gap closed: a second message says nothing of it
    cert = led.erase(subject=BOB, reason="DSR-1")
    assert "detector" not in erasure_message(cert.to_dict())


def test_verify_erasure_lists_the_unreached_candidates_as_outstanding(led):
    led.put_source(EMAIL, "mail://1", L)
    led.scanners = []
    led.put_source("Bob's HR note", "hr://bob", {**L, "subjects": [BOB]})
    cert = led.erase(subject=BOB, reason="DSR-2").to_dict()
    check = verify_erasure(led.conn, cert, led.hasher, subjects=[BOB])
    assert check.ok and not check.complete
    (line,) = check.outstanding
    assert line.startswith("1 record where a detector found the subject") and BOB in line
    second = led.erase(subject=BOB, reason="DSR-2", promote_candidates=True).to_dict()
    assert verify_erasure(led.conn, second, led.hasher, subjects=[BOB]).complete


def test_the_command_says_what_is_not_yet_done_and_exits_3(led, tmp_path, capsys):
    """No problem but something outstanding: the headline says so and the exit status is 3, not 0 (0 is complete)."""
    led.put_source(EMAIL, "mail://1", L)
    led.scanners = []
    led.put_source("Bob's HR note", "hr://bob", {**L, "subjects": [BOB]})
    path = tmp_path / "cert.json"
    path.write_text(json.dumps(led.erase(subject=BOB, reason="DSR-2").to_dict()))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", BOB])
    out = capsys.readouterr().out
    assert e.value.code == 3 and out.splitlines()[0] == "checked 1 erased record: no leftovers; 1 not yet done", out
    assert "  not yet done: 1 record where a detector found the subject" in out
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", BOB, "--json"])
    got = json.loads(capsys.readouterr().out)
    assert e.value.code == 3 and got["ok"] and not got["complete"]
    path.write_text(json.dumps(led.erase(subject=BOB, reason="DSR-2", promote_candidates=True).to_dict()))
    assert main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", BOB]) in (None, 0)
    assert capsys.readouterr().out.splitlines()[0].endswith(": no leftovers")


def test_a_dsr_request_for_a_candidate_only_subject_isnt_204(led):
    """`holds_subject` counts a proposed candidate, in plaintext or as the hash an erasure left, so the DSR routes never
    answer 204 while one exists; an erasure that runs while another waits (`settled_first`, AY-18) answers as a retry
    would, with the count; a dismissal ends it."""
    rid = led.put_source(EMAIL, "mail://1", L)
    assert led.holds_subject(BOB) and led.unreached_candidates(BOB) == 1
    assert led.holds_subject("person:Bob.Smith@EXAMPLE.com")  # folded, as the platforms spell it
    first = led.erase(subject=BOB, reason="DSR-3", settled_first=True)
    assert first.records == [] and first.scope["candidates"] == {"removed": 0, "records_not_reached": 1, "hashed": 1}
    assert led.holds_subject(BOB), "the hashed row still stands for the subject"
    again = led.erase(subject=BOB, reason="DSR-3 (retry)", settled_first=True)
    assert again.scope["candidates"]["records_not_reached"] == 1
    led.dismiss_detection("mail://1", subject=BOB, reason="a test address")
    assert not led.holds_subject(BOB) and led.unreached_candidates(BOB) == 0
    assert led.get(rid)["status"] == "active"


# ------------------------------------------------------------------ BY-5: the form erasure acts on


class Proposer:
    name, destination = "custom-ner", "local"

    def __init__(self, cands=(), subjects=()):
        self.cands, self.subs = cands, subjects

    def scan(self, text, uri, labels):
        return Verdict(False, raises={"pii": True, **({"subjects": list(self.subs)} if self.subs else {})},
                       candidates=tuple(Candidate(s, "EMAIL_ADDRESS", 0.9) for s in self.cands))


def test_a_scanners_subjects_out_of_form_are_dropped(led, caplog):
    bad = ["zed@example.com", " ", "group:id:5f1c", "person:carol@example.com\n", "person:dan\x07@example.com"]
    led.scanners = [Proposer([*bad, "person:Eve@Example.com", "employee:ID-7"], subjects=["  ", "group:eng", "user:F@x.com"])]
    with caplog.at_level(logging.WARNING, logger="receiptdb.scanners"):
        rid = led.put_source("A memo", "memo://1", L)
    assert [c["subject"] for c in candidates(led)] == ["employee:ID-7", "person:eve@example.com"]  # a raise isn't a row
    assert "user:f@x.com" in led.get(rid)["subjects"] and not {"  ", "group:eng"} & set(led.get(rid)["subjects"])
    (v,) = led.verdicts(rid)
    assert v["outcome"] == "raised" and v["detail"]["subjects_dropped"] == 7
    (warning,) = [r.getMessage() for r in caplog.records if "not in the form" in r.getMessage()]
    assert "custom-ner" in warning and "7 data subject" in warning
    assert not any(b.strip() and b.strip() in warning for b in bad), "the warning names a subject"
    # A raise of nothing but subjects out of form is no raise.
    led.scanners = [Proposer(subjects=["group:eng"])]
    led.scanners[0].scan = lambda text, uri, labels: Verdict(False, raises={"subjects": ["group:eng"]})
    other = led.put_source("Another memo", "memo://2", L)
    assert [v["outcome"] for v in led.verdicts(other)] == []  # nothing raised: an active source keeps no verdict of it


def test_a_promotion_out_of_form_is_refused(led):
    rid = led.put_source("The quarterly report.", "memo://1", L)
    led.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) VALUES (%s, 'alice@example.com', "
                     "'EMAIL_ADDRESS')", (rid,))  # a row stored before the check
    with pytest.raises(ReceiptError, match="not in the form erasure acts on"):
        led.promote_candidate("alice@example.com", reason="an operator confirmed it")
    assert led.subject_candidates()[0]["subject"] == "alice@example.com"  # listable
    out = led.dismiss_detection("memo://1", subject="alice@example.com", reason="a stray form")
    assert out["candidates"] == 1 and led.subject_candidates() == []


def test_a_whitespace_subject_is_refused(led):
    for bad in ([" "], ["\t\n"], ["person:a@x.com", "  "]):
        with pytest.raises(LabelError):
            led.put_source("A memo", "memo://w", {**L, "subjects": bad})
    assert led.put_source("A memo", "memo://w", {**L, "subjects": ["person:a@x.com"]})


# ------------------------------------------------------------------ BZ-10, BZ-24: many records at once


def test_dismiss_by_prefix_and_everywhere(led):
    ids = [led.put_source(f"{EMAIL} ({i})", f"mail://team/{i}", L) for i in range(5)]
    own = led.put_source(f"{EMAIL} (declared)", "mail://team/own", {**L, "subjects": [BOB], "pii": True})
    elsewhere = led.put_source(f"{EMAIL} (elsewhere)", "mail://other/1", L)
    out = led.dismiss_detection(prefix="mail://team/", label="pii", reason="a test address", batch=2)
    assert out["batches"] == 3 and out["records"] == 6, out  # the five and the declared one, whose detected pii goes
    assert all(led.get(i)["pii"] is False for i in ids)
    assert led.get(own)["pii"] is True and led.get(elsewhere)["pii"] is True  # a declaration stands; outside the prefix
    with pytest.raises(ReceiptError, match="or a subject everywhere"):  # CH-4: asked for by name, never the default
        led.dismiss_detection(subject=BOB, reason="a test address")
    out = led.dismiss_detection(subject=BOB, everywhere=True, reason="a test address", batch=4)
    assert out["candidates"] == 7 and out["batches"] == 2, out
    assert all(c["status"] == "dismissed" for c in candidates(led))
    assert BOB in led.get(own)["subjects"]  # the caller's own subject is never touched
    dismissals = [e for e in events(led, "relabel") if e.get("change") == "dismiss"]
    assert len(dismissals) == 5 and all("records" in e or "uri" in e for e in dismissals)
    with pytest.raises(ReceiptError, match="a URI, a prefix or a record ID"):
        led.dismiss_detection(label="pii", reason="everywhere")
    with pytest.raises(NotFoundError, match="nothing a detector raised"):
        led.dismiss_detection(prefix="mail://none/", subject=BOB, reason="nothing there")


def test_a_large_promotion_commits_in_batches(led, monkeypatch):
    ids = sorted(led.put_source(f"{EMAIL} ({i})", f"mail://{i}", L) for i in range(5))
    calls = {"n": 0}
    real = Ledger._redetect

    def failing(self, *a, **kw):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("the database went away")
        return real(self, *a, **kw)
    with monkeypatch.context() as m:
        m.setattr(Ledger, "_redetect", failing)
        with pytest.raises(RuntimeError):
            led.promote_candidate(BOB, reason="confirmed", batch=2)
    promoted = [c["record_id"] for c in candidates(led) if c["status"] == "promoted"]
    assert promoted == ids[:2], "the first batch stays committed"
    out = led.promote_candidate(BOB, reason="confirmed", batch=2)
    assert out["promoted"] == 3 and out["already_promoted"] == 2 and out["batches"] == 2, out
    assert all(BOB in led.get(i)["subjects"] for i in ids)
    assert len([e for e in events(led, "relabel") if e.get("change") == "promote"]) == 3
    assert led.promote_candidate(BOB, reason="confirmed")["promoted"] == 0  # already promoted: says so


def test_a_promotion_inside_an_erasure_is_one_transaction(led):
    for i in range(5):
        led.put_source(f"{EMAIL} ({i})", f"mail://{i}", L)
    cert = led.erase(subject=BOB, reason="DSR", promote_candidates=True)
    assert cert.scope["candidates"]["promoted"] == 5 and len(cert.records) >= 5


# ------------------------------------------------------------------ BZ-10: a rescan under the lists in force now


def allowing(led, tmp_path, *terms):
    allow = tmp_path / "allow.txt"
    allow.write_text("".join(f"{t}\n" for t in terms))
    led.scanners = [detector(allow=pii.read_allow(str(allow)), allow_file=str(allow))]
    return allow


def test_a_rescan_drops_what_the_allow_list_now_allows(led, tmp_path):
    allow = allowing(led, tmp_path)
    role = [led.put_source(f"{ROLE} ({i})", f"mail://{i}", L) for i in range(4)]
    kept = led.put_source(f"{ROLE} (kept)", "mail://kept", L)
    led.promote_candidate(LEGAL, uri="mail://kept", reason="the firm's counsel is a person here")
    both = led.put_source(f"{ROLE} And carol@other.test.", "mail://both", L)
    gone = led.put_source(f"{ROLE} (dismissed)", "mail://gone", L)
    led.dismiss_detection("mail://gone", label="pii", reason="a role address")
    assert all(led.get(r)["pii"] for r in role) and len(candidates(led)) == 8
    allow.write_text("legal@firm.example\n")  # after the scan: the operator's fix
    assert led.pii_scan()["scanned"] == 0, "the plain scan has nothing to do: each has a verdict"
    out = led.pii_scan(rescan=True)
    # Cleared: the four and the promoted one's `pii`; removed: the five proposed rows and the dismissed record's.
    assert out["scanned"] == 7 and out["cleared"] == 5 and out["candidates_removed"] == 6, out
    assert all(led.get(r)["pii"] is False and led.get(r)["subjects"] == [] for r in role)
    assert led.get(kept)["pii"] is False and led.get(kept)["subjects"] == [LEGAL], "a person's promotion stands"
    assert led.get(both)["pii"] is True and [c["subject"] for c in candidates(led, both)] == ["person:carol@other.test"]
    assert detected(led, gone).get("dismissed", {}).get("pii"), "a dismissal stands"
    groups = {(g["subject"], g["status"]): g["count"] for g in led.subject_candidates(status=None)}
    assert groups == {(LEGAL, "promoted"): 1, ("person:carol@other.test", "proposed"): 1}, groups
    assert len([e for e in events(led, "relabel") if e.get("change") == "rescan"]) == 5
    again = led.pii_scan(rescan=True)  # what it raised on now: both; nothing changes
    assert again["scanned"] == 1 and again["relabelled"] == 0 and again["cleared"] == 0, again


def test_a_rescan_keeps_the_hash_an_erasure_left(led):
    led.put_source(EMAIL, "mail://1", L)
    scanners, led.scanners = led.scanners, []
    led.put_source("Bob's HR note", "hr://bob", {**L, "subjects": [BOB]})
    led.scanners = scanners
    led.erase(subject=BOB, reason="DSR")
    (row,) = candidates(led)
    out = led.pii_scan(rescan=True)
    assert out["scanned"] == 1 and out["candidates_removed"] == 0
    assert candidates(led) == [row], "no plaintext row beside the erasure's hash"


def test_a_rescan_in_an_outage_changes_nothing(led):
    rids = [led.put_source(f"{EMAIL} ({i})", f"mail://{i}", L) for i in range(3)]
    before = ([led.verdicts(r) for r in rids], [detected(led, r) for r in rids], candidates(led))

    def down(texts):
        raise RuntimeError("the analyzer is down")
    led.scanners = [detector(analyze=down)]
    out = led.pii_scan(rescan=True)
    assert out["errors"] == 3 and out["relabelled"] == 0 and out["cleared"] == 0
    assert ([led.verdicts(r) for r in rids], [detected(led, r) for r in rids], candidates(led)) == before


def test_a_rescan_applies_the_promotion_rule_turned_on(led):
    """CH-1: the rule turned on after the scan promotes the proposed row, as the record now carries the subject."""
    rid = led.put_source(EMAIL, "mail://1", L)
    assert [c["status"] for c in candidates(led)] == ["proposed"] and led.unreached_candidates(BOB) == 1
    led.scanners = [detector(promote=["EMAIL_ADDRESS"])]
    out = led.pii_scan(rescan=True)
    assert out["rule_changed"] == 1 and out["candidates_removed"] == 0, out
    assert [(c["status"], c["decided_by"]) for c in candidates(led)] == [("promoted", "rule")]
    assert led.get(rid)["subjects"] == [BOB] and led.unreached_candidates(BOB) == 0
    assert led.erase(subject=BOB, reason="DSR").records


def test_a_rescan_applies_the_promotion_rule_turned_off(led):
    """CH-1: the rule turned off after the scan proposes the row it promoted, as the record no longer carries the
    subject: listed as proposed, promotable, and a DSR request isn't answered 204."""
    led.scanners = [detector(promote=["EMAIL_ADDRESS"])]
    rid = led.put_source(EMAIL, "mail://1", L)
    assert [(c["status"], c["decided_by"]) for c in candidates(led)] == [("promoted", "rule")]
    led.scanners = [detector()]
    out = led.pii_scan(rescan=True)
    assert out["rule_changed"] == 1 and out["candidates_removed"] == 0, out
    assert [(c["status"], c["decided_by"]) for c in candidates(led)] == [("proposed", None)]
    assert led.get(rid)["subjects"] == [] and led.holds_subject(BOB) and led.unreached_candidates(BOB) == 1
    assert led.promote_candidate(BOB, reason="confirmed")["promoted"] == 1
    again = led.pii_scan(rescan=True)  # a person's promotion stands under the rule turned off
    assert again["rule_changed"] == 0 and [c["status"] for c in candidates(led)] == ["promoted"]
    assert led.erase(subject=BOB, reason="DSR").records


def test_a_rescan_waits_for_an_erasures_descendants_rather_than_deadlocking(led, tmp_path):
    """CH-2: the rescan writes the candidate rows after the relabel has locked the record's descendants, as a promotion
    and a dismissal do (BT-9), so over an answer built on a source that declares the subject and one where it is only a
    candidate it waits for the erasure instead of holding the row the erasure rewrites; it reads the rows again after."""
    import threading

    from tests.helpers import wait_for
    scanners, led.scanners = led.scanners, []
    declared = led.put_source("The quarterly figures are attached.", "mail://declared", {**L, "subjects": [BOB]})
    led.scanners = scanners
    gap = led.put_source(EMAIL, "mail://gap", L)
    answer = led.record_answer("What was sent?", "The figures and a contract.", [declared, gap], "test")
    allowing(led, tmp_path, "bob.smith@example.com")
    other = Ledger.connect(schema=SCHEMA)
    try:
        with other.conn.transaction():
            other.conn.execute("SELECT id FROM records WHERE id = %s FOR UPDATE", (declared,))  # as `_erase_seed`
            other.conn.execute("SELECT id FROM records WHERE id = %s FOR UPDATE", (answer,))    # as `_erase_decide`
            pid = led.conn.execute("SELECT pg_backend_pid() AS p").fetchone()["p"]
            out, failed = {}, []

            def run():
                try:
                    out.update(led.pii_scan(rescan=True))
                except Exception as e:  # noqa: BLE001 - the deadlock this test is about
                    failed.append(e)
            t = threading.Thread(target=run)
            t.start()
            wait_for(lambda: other.conn.execute("SELECT 1 FROM pg_stat_activity WHERE pid = %s AND wait_event_type = "
                                                "'Lock'", (pid,)).fetchone(), "the rescan waiting for the answer")
            other.conn.execute("UPDATE subject_candidates SET subject = %s WHERE subject = %s",   # as `_erase`
                               (led.hasher.keyed(BOB), BOB))
        t.join(30)
        assert not t.is_alive() and failed == []
        assert out["cleared"] == 1 and out["candidates_removed"] == 1, out  # the hashed row, read again, is stale
        assert candidates(led) == [] and led.get(gap)["pii"] is False
    finally:
        other.close()


@pytest.mark.parametrize("down", ["ner", "pii"])
def test_a_rescan_with_one_of_two_detectors_down_changes_nothing(led, down):
    """CH-3: a record a detector couldn't analyse in the rescan is left as it was and counted in `errors`; what the
    other finds now doesn't replace what the one down found."""
    led.scanners = [detector(), Ner()]
    rid = led.put_source(f"{EMAIL} Customer C-17.", "mail://1", L)
    before = (led.verdicts(rid), detected(led, rid), candidates(led))
    assert [c["subject"] for c in before[2]] == ["customer:c-17", BOB]

    def failing(texts):
        raise RuntimeError("the analyzer is down")
    led.scanners = [detector(analyze=failing), Ner()] if down == "pii" else [detector(), Ner(down=True)]
    out = led.pii_scan(rescan=True)
    assert out["scanned"] == 1 and out["errors"] == 1 and out["candidates_removed"] == 0, out
    assert (led.verdicts(rid), detected(led, rid), candidates(led)) == before
    assert led.holds_subject(BOB)


def test_the_lists_are_read_again_when_their_files_change(led, tmp_path, caplog):
    allow = allowing(led, tmp_path)
    deny = tmp_path / "deny.txt"
    deny.write_text("CUSTOMER_ID: Falcon\n")
    d = detector(allow=pii.read_allow(str(allow)), allow_file=str(allow), deny=pii.read_deny(str(deny)),
                 deny_file=str(deny), entities=["EMAIL_ADDRESS"])
    assert d.scan("legal@firm.example", "u://", None).raises.get("pii") is True
    allow.write_text("legal@firm.example\n")
    assert not d.scan("legal@firm.example", "u://", None).raises  # no restart
    deny.write_text("CUSTOMER_ID: Falcon\nPROJECT: Osprey\n")
    d.scan("x", "u://", None)
    assert set(d.deny) == {"CUSTOMER_ID", "PROJECT"} and "PROJECT" in d.entities
    deny.write_text("not a line of a deny list\n")
    with caplog.at_level(logging.ERROR, logger="receiptdb.pii"):
        d.scan("x", "u://", None)
        d.scan("x", "u://", None)
    assert set(d.deny) == {"CUSTOMER_ID", "PROJECT"}, "a file that no longer parses keeps the lists in force"
    assert len([r for r in caplog.records if "RECEIPTDB_PII_DENY_FILE" in r.getMessage()]) == 1  # once per change
    allow.unlink()
    assert not d.scan("legal@firm.example", "u://", None).raises  # a file gone: the lists as they were


# ------------------------------------------------------------------ BZ-26: the backlog of proposals


def test_the_backlog_of_proposals_in_status_and_metrics(led):
    assert led.operational_stats()["pii"] == {"candidates_proposed": 0, "candidates_oldest_seconds": 0.0}
    led.put_source(EMAIL, "mail://1", L)
    led.put_source(f"{EMAIL} And carol@other.test.", "mail://2", L)
    led.conn.execute("UPDATE subject_candidates SET found_at = now() - interval '3 days' "
                     "WHERE subject = 'person:carol@other.test'")
    stats = led.operational_stats()["pii"]
    assert stats["candidates_proposed"] == 2 and 3 * 86400 - 60 < stats["candidates_oldest_seconds"] < 3 * 86400 + 60
    body = metrics.render(sample=lambda: {"queues": {"default": led.operational_stats()}})[0].decode()
    assert 'receiptdb_pii_candidates_proposed{tenant="default"} 2.0' in body
    assert 'receiptdb_pii_candidates_oldest_seconds{tenant="default"}' in body
    led.promote_candidate("person:carol@other.test", reason="confirmed")
    assert led.operational_stats()["pii"]["candidates_proposed"] == 1


def test_candidates_since(led):
    led.put_source(EMAIL, "mail://1", L)
    led.put_source("Write to carol@other.test.", "mail://2", L)
    led.conn.execute("UPDATE subject_candidates SET found_at = '2026-01-01' WHERE subject = %s", (BOB,))
    assert [g["subject"] for g in led.subject_candidates(since="2026-06-01T00:00:00Z")] == ["person:carol@other.test"]
    assert len(led.subject_candidates(since="2025-12-31")) == 2
    with pytest.raises(LabelError):
        led.subject_candidates(since="last week")
