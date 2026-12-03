"""Retention requirements that defer erasure (ADR-0026, roadmap M3-15): a kind kept at least N days, with the
obligation it meets, keeps a record through an erasure as a legal hold does, until nothing keeps it."""

import psycopg
import pytest
from fastapi.testclient import TestClient

from receiptdb import Ledger, NotFoundError, ReceiptError
from receiptdb.ledger import RECORD_KINDS
from receiptdb.server import create_app

ALICE = "person:alice@example.com"
BASE = {"trust": "verified", "license": "internal"}
FINRA = "FINRA 4511, SEC 17a-4(b)(4)"


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_retention_req")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led):
    src = led.put_source("Alice's ticket: refund request", "ticket://1", {**BASE, "subjects": [ALICE]})
    chunk = led.derive("chunk", "refund request", [src], "split@1")
    answer = led.record_answer("refund status?", "approved", [chunk], "agent@1", asked_by="desk-7")
    return src, chunk, answer


def status(led, rid):
    return led.get(rid)["status"]


def age(led, rid, days):
    """As if the record had been created `days` ago."""
    led.conn.execute("UPDATE records SET created_at = now() - make_interval(days => %s) WHERE id = %s", (days, rid))


def test_a_requirement_keeps_its_kind_through_an_erasure_and_says_why(led):
    src, chunk, answer = setup(led)
    q = led.place_retention_requirement("answer", 2190, authority=FINRA, reason="broker-dealer communications",
                                        created_by="compliance")
    assert q["id"].startswith("ret_") and q["retired_at"] is None and q["held"] == 0

    cert = led.erase(subject=ALICE, reason="GDPR Art. 17 request #9")
    assert status(led, src) == status(led, chunk) == "erased"
    assert status(led, answer) == "held" and "approved" in led.get(answer)["payload"]  # kept, out of retrieval
    (kept,) = cert.held
    assert kept["id"] == answer and kept["holds"] == []
    (why,) = kept["retention"]
    assert why["id"] == q["id"] and why["authority"] == FINRA and why["until"][:4].isdigit()
    reason = led.conn.execute("SELECT status_reason FROM records WHERE id = %s", (answer,)).fetchone()["status_reason"]
    assert reason.startswith("retained until ") and FINRA in reason and reason.endswith("GDPR Art. 17 request #9")
    # The data subject's copy states the ground and the date (Art. 17(3)(b)); it names no third party.
    mine = cert.to_dict(for_subject=True)["held"]
    assert mine == [{"id": answer, "kind": "answer", "holds": [], "retention": [why]}]
    event = led.events(ops=("erase",))[-1]["detail"]
    assert event["requirements"] == [q["id"]] and event["held"] == 1
    assert led.retention_requirement(q["id"])["held"] == 1

    assert led.complete_deferred_erasures() == []  # still within the period: nothing completes
    assert status(led, answer) == "held"


def test_a_deferred_erasure_completes_when_the_period_ends(led):
    src, chunk, answer = setup(led)
    led.place_retention_requirement("answer", 30, authority="EU AI Act Art. 19", reason="logs")
    led.erase(subject=ALICE, reason="request #10")
    assert status(led, answer) == "held"
    age(led, answer, 31)
    dry = led.complete_deferred_erasures(dry_run=True)
    assert [r for c in dry for r, _ in c.records] == [answer] and status(led, answer) == "held"
    (done,) = led.complete_deferred_erasures()
    assert done.scope["after_retention"] is True and done.reason == "request #10" and done.scope["subject_hash"]
    assert [r for r, _ in done.records] == [answer] and not done.held
    assert status(led, answer) == "erased" and led.get(answer)["payload"] == ""
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0
    assert led.complete_deferred_erasures() == []


def held_answers(led, uri: str, n: int, reason: str) -> list[str]:
    """`n` answers built on `uri`, erased by it with `reason` and kept by a requirement whose period has ended."""
    if not led.retention_requirements():
        led.place_retention_requirement("answer", 30, authority="EU AI Act Art. 19", reason="logs")
    chunk = led.derive("chunk", "tickets", [led.put_source(f"Tickets at {uri}", uri, BASE)], "split@1")
    answers = [led.record_answer(f"question {i}?", "answer", [chunk], "agent@1") for i in range(n)]
    led.erase(uri=uri, reason=reason)
    for a in answers:
        age(led, a, 31)
    return answers


def failing_erase(monkeypatch, fails):
    """`Ledger._erase` raising, as the server's cascade ceiling would, on the calls `fails(call number, reason)` picks."""
    from receiptdb.ledger import CascadeTimeoutError
    original, calls = Ledger._erase, []

    def erase(self, seed, params, scope, reason, *a, **kw):
        calls.append(reason)
        if fails(len(calls), reason):
            raise CascadeTimeoutError("erase exceeded its 600 s ceiling and was rolled back")
        return original(self, seed, params, scope, reason, *a, **kw)
    monkeypatch.setattr(Ledger, "_erase", erase)
    return calls


def test_a_deferred_erasure_completes_in_batches_each_committed(led, monkeypatch):
    """Review AY-8: completion was one transaction, so one that hit the server's ceiling rolled back every time and
    made no progress across runs. Each batch now commits: a run cut short keeps what it did, the next one goes on."""
    from receiptdb.ledger import DeferredErasureError
    answers = held_answers(led, "ticket://many", 5, "request #20")
    failing_erase(monkeypatch, lambda n, _: n == 3)
    with pytest.raises(DeferredErasureError) as e:
        led.complete_deferred_erasures(batch=2)
    assert [len(c.records) for c in e.value.completed] == [2, 2]
    assert e.value.failed == [{"reason": "request #20", "scope": e.value.failed[0]["scope"], "records": 1,
                               "error": "erase exceeded its 600 s ceiling and was rolled back"}]
    (left,) = [a for a in answers if status(led, a) == "held"]  # the batches go in ID order; the rest are erased
    monkeypatch.undo()
    (last,) = led.complete_deferred_erasures(batch=2)
    assert [r for r, _ in last.records] == [left] and {status(led, a) for a in answers} == {"erased"}
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0


def test_a_batch_a_deadlock_aborted_leaves_the_others_to_complete(led, monkeypatch):
    """EA-3: a batch's server error that is psycopg's `OperationalError` (a deadlock with a write, BF-1's shape) was
    taken for a lost connection, ending the run for the erasures after it, none of them listed. It is the batch's: that
    erasure stays deferred and is listed, the others complete; only a connection gone ends the run."""
    from receiptdb.ledger import DeferredErasureError
    stuck = held_answers(led, "ticket://deadlocked", 2, "request #23")
    fine = held_answers(led, "ticket://after", 2, "request #24")
    original = Ledger._erase

    def erase(self, seed, params, scope, reason, *a, **kw):
        if reason == "request #23":
            raise psycopg.errors.DeadlockDetected("deadlock detected")
        return original(self, seed, params, scope, reason, *a, **kw)

    monkeypatch.setattr(Ledger, "_erase", erase)
    with pytest.raises(DeferredErasureError) as e:
        led.complete_deferred_erasures()
    assert [status(led, a) for a in stuck + fine] == ["held", "held", "erased", "erased"]
    assert [(f["reason"], f["records"], f["error"]) for f in e.value.failed] == [("request #23", 2, "deadlock detected")]

    def gone(self, *a, **kw):
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    monkeypatch.setattr(Ledger, "_erase", gone)
    with pytest.raises(psycopg.OperationalError, match="server closed"):  # no database: nothing else can complete
        led.complete_deferred_erasures()
    monkeypatch.undo()
    assert len(led.complete_deferred_erasures()) == 1 and {status(led, a) for a in stuck} == {"erased"}


def test_one_erasure_that_fails_leaves_the_others_to_complete(led, monkeypatch, capsys):
    """Review AY-8: one group that raised rolled back all the others, every night. Now it stays deferred, is listed
    (its URI only as the log carries it) and the run fails; the others complete."""
    from receiptdb import cli
    from receiptdb.ledger import DeferredErasureError
    stuck = held_answers(led, "ticket://stuck", 2, "request #21")
    fine = held_answers(led, "ticket://fine", 2, "request #22")
    failing_erase(monkeypatch, lambda _, reason: reason == "request #21")
    with pytest.raises(DeferredErasureError, match="2 records held back from the erasure 'request #21' stay held") as e:
        led.complete_deferred_erasures()
    assert [status(led, a) for a in stuck + fine] == ["held", "held", "erased", "erased"]
    assert [len(c.records) for c in e.value.completed] == [2]
    (failed,) = e.value.failed
    assert failed["records"] == 2 and failed["scope"]["uri"] == led.hasher.keyed("ticket://stuck")

    import json
    with pytest.raises(SystemExit) as e:  # the nightly job: what completes is reported, and the exit status is 1
        cli.main(["--schema", "receipt_test_retention_req", "retention", "--complete-only", "--json"])
    assert e.value.code == cli.EXIT_FAILED
    out = json.loads(capsys.readouterr().out)
    assert out["completed"] == [] and [f["reason"] for f in out["failed"]] == ["request #21"]
    assert "ticket://stuck" not in json.dumps(out)

    with TestClient(create_app(schema="receipt_test_retention_req", api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/retention/complete")
        assert r.status_code == 500 and r.json()["error"] == "DeferredErasureError"
        assert r.json()["completed_erasures"] == [] and r.json()["failed"][0]["records"] == 2
    monkeypatch.undo()
    assert len(led.complete_deferred_erasures()) == 1 and {status(led, a) for a in stuck} == {"erased"}


def test_the_route_commits_each_batch_whatever_the_pooler_mode(led, monkeypatch):
    """Review BH-1: behind a transaction-mode pooler every request is one transaction, so the route's batches were
    savepoints in it: nothing committed, and the locks were held, until the response. The route now completes on a
    connection of its own there, so each batch is visible to another session before the next starts."""
    from receiptdb import ledger as ledger_module
    answers = held_answers(led, "ticket://route", 4, "request #23")
    monkeypatch.setattr(ledger_module, "COMPLETION_BATCH", 2)
    original, seen = Ledger._erase, []

    def erase(self, *a, **kw):
        seen.append([status(led, x) for x in answers])  # read by another session: committed or not
        return original(self, *a, **kw)
    monkeypatch.setattr(Ledger, "_erase", erase)
    with TestClient(create_app(schema="receipt_test_retention_req", api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/retention/complete")
    assert r.status_code == 200 and [len(x["records"]) for x in r.json()["completed_erasures"]] == [2, 2]
    assert [sorted(s) for s in seen] == [["held"] * 4, ["erased", "erased", "held", "held"]]  # the batches go in ID order
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0


def test_retiring_a_requirement_releases_what_it_kept_at_the_next_completion(led):
    src, chunk, answer = setup(led)
    q = led.place_retention_requirement("answer", 2190, authority=FINRA, reason="communications")
    led.erase(uri="ticket://1", reason="withdrawn")
    retired = led.retire_retention_requirement(q["id"], "placed on the wrong kind", retired_by="compliance")
    assert retired["retired_at"] and retired["held"] == 0 and retired["retire_reason"] == "placed on the wrong kind"
    assert status(led, answer) == "held"  # nothing happens until a completion runs
    (done,) = led.complete_deferred_erasures()
    assert [r for r, _ in done.records] == [answer] and status(led, answer) == "erased"
    with pytest.raises(ReceiptError, match="already retired"):
        led.retire_retention_requirement(q["id"], "again")
    with pytest.raises(NotFoundError):
        led.retire_retention_requirement("ret_missing", "nope")
    assert led.retention_requirements() == [] and len(led.retention_requirements(include_retired=True)) == 1
    ops = [e["op"] for e in led.events(ops=("retention_requirement", "retention_requirement_retired"))]
    assert ops == ["retention_requirement", "retention_requirement_retired"]


def test_a_hold_and_a_requirement_each_keep_the_record_until_both_let_go(led):
    src, chunk, answer = setup(led)
    q = led.place_retention_requirement("answer", 2190, authority=FINRA, reason="communications")
    hold = led.place_hold("Doe v. Acme", uri="ticket://1", reason="litigation")
    cert = led.erase(subject=ALICE, reason="request #11")
    kept = {h["id"]: h for h in cert.held}
    assert [h["id"] for h in kept[answer]["holds"]] == [hold["id"]] and [x["id"] for x in kept[answer]["retention"]] == [q["id"]]
    assert kept[src]["retention"] == [] and kept[src]["holds"]  # a source isn't retained: only the hold keeps it
    released = led.release_hold(hold["id"], "settled")
    done = {r["id"] for c in released["completed_erasures"] for r in c["records"]}
    assert done == {src, chunk} and status(led, answer) == "held"  # the requirement still keeps the answer
    led.retire_retention_requirement(q["id"], "obligation ended")
    (last,) = led.complete_deferred_erasures()
    assert [r for r, _ in last.records] == [answer] and status(led, answer) == "erased"


def test_the_longer_period_wins_over_an_age_limit_and_the_certificate_says_so(led):
    _, chunk, answer = setup(led)
    old = led.record_answer("older question?", "an older answer", [chunk], "agent@1", asked_by="desk-7")
    age(led, old, 400)
    age(led, answer, 400)
    led.place_retention_requirement("answer", 2190, authority=FINRA, reason="communications")
    cert = led.apply_retention("answer", 365)
    assert cert.records == [] and {h["id"] for h in cert.held} == {old, answer}
    assert all(h["retention"][0]["authority"] == FINRA for h in cert.held)
    assert status(led, old) == "held"


def test_requirements_are_checked(led):
    for kwargs in ({"keep_days": 0}, {"keep_days": -3}, {"keep_days": 1.5}, {"keep_days": True}):
        with pytest.raises(ReceiptError):
            led.place_retention_requirement("answer", kwargs["keep_days"], authority=FINRA, reason="r")
    with pytest.raises(ReceiptError):
        led.place_retention_requirement("answer", 10, authority="", reason="r")
    with pytest.raises(ReceiptError):
        led.place_retention_requirement("", 10, authority=FINRA, reason="r")
    with pytest.raises(ReceiptError):  # the authority is logged for good and given to data subjects (ADR-0019)
        led.place_retention_requirement("answer", 10, authority="per counsel jane@acme.com", reason="r")


def test_a_kind_the_ledger_doesnt_write_is_refused_with_the_choices(led):
    """M3-36 (AY-4): `answers` for `answer` deferred nothing, silently, so a kind is one of the ledger's."""
    with pytest.raises(ReceiptError) as e:
        led.place_retention_requirement("answers", 10, authority=FINRA, reason="r")
    assert all(k in str(e.value) for k in RECORD_KINDS)
    assert led.retention_requirements() == []
    for kind in RECORD_KINDS:
        assert led.place_retention_requirement(kind, 10, authority=FINRA, reason="r")["kind"] == kind


def test_a_requirement_with_no_records_of_its_kind_says_so(led):
    led.place_retention_requirement("summary", 10, authority=FINRA, reason="r")
    assert led.retention_requirements()[0]["records"] == 0
    setup(led)
    led.place_retention_requirement("answer", 10, authority=FINRA, reason="r")
    assert {q["kind"]: q["records"] for q in led.retention_requirements()} == {"summary": 0, "answer": 1}


def test_the_kind_is_refused_over_http(led):
    with TestClient(create_app(schema="receipt_test_retention_req", api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/retention/requirements", json={"kind": "answers", "keep_days": 5, "authority": FINRA, "reason": "r"})
        assert r.status_code in (400, 422) and "answer" in r.text
        assert c.get("/v1/retention/requirements").json() == {"requirements": []}


def test_over_http_placing_needs_admin_and_listing_audit(led):
    with TestClient(create_app(schema="receipt_test_retention_req", api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        q = c.post("/v1/retention/requirements", json={"kind": "answer", "keep_days": 2190, "authority": FINRA,
                                                       "reason": "communications"})
        assert q.status_code == 200, q.text
        assert c.post("/v1/retention/requirements", json={"kind": "answer", "keep_days": 0, "authority": FINRA,
                                                          "reason": "r"}).status_code == 422
        assert [x["id"] for x in c.get("/v1/retention/requirements").json()["requirements"]] == [q.json()["id"]]
        assert c.post("/v1/retention/complete").json() == {"completed_erasures": []}
        r = c.post(f"/v1/retention/requirements/{q.json()['id']}/retire", json={"reason": "done"})
        assert r.status_code == 200 and r.json()["retired_at"]
    from receiptdb.server import ROUTE_SCOPES
    assert ROUTE_SCOPES[("GET", "/v1/retention/requirements")] == "audit"
    for route in (("POST", "/v1/retention/requirements"), ("POST", "/v1/retention/complete"),
                  ("POST", "/v1/retention/requirements/{requirement_id}/retire")):
        assert route not in ROUTE_SCOPES  # admin: a route missing from the map fails closed


def test_concurrent_hold_releases_queue_instead_of_deadlocking(led):
    """Review of M3-15: completing deferred erasures locks `holds`; a release that took that lock after its own UPDATE
    of the row deadlocked against another release doing the same. The lock is now taken first."""
    import threading

    a = led.place_hold("A", uri="doc://a", reason="a")
    b = led.place_hold("B", uri="doc://b", reason="b")
    barrier, errors = threading.Barrier(2), []

    def release(hold_id):
        other = Ledger.connect(schema="receipt_test_retention_req")
        try:
            with other.conn.transaction():
                barrier.wait()
                other.release_hold(hold_id, "done")
                # hold the transaction open briefly so both releases overlap
                other.conn.execute("SELECT pg_sleep(0.2)")
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            other.close()

    threads = [threading.Thread(target=release, args=(h["id"],)) for h in (a, b)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == [], errors
    assert all(h["released_at"] for h in led.holds(include_released=True))
