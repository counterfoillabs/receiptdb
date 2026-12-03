"""The RC1 security review (2026-11-30, Fable), the data paths: composed SQL, erasure's completeness, hashed
identifiers, file and text parsing, the MCP tools and the unbounded work one request can ask for. RECEIPTDB_HUNT=1.
A probe that passes holds; one that fails is a finding. The database probes were written from the code and the
existing fixtures and not run during the review (the shared database was busy): `led` skips without Postgres."""

import time
from unittest.mock import MagicMock, patch

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.answerdiff import diff_words
from receiptdb.ledger import ReasonError

SCHEMA = "receipt_hunt_rc1sec_data"
L = {"trust": "verified", "license": "internal"}
RAE = "person:rae@example.com"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


# ---------------------------------------------------------------------------------------------- database-free


def _seconds(n: int) -> float:
    old, new = "a b " * n, "b a " * n  # two answers of the same two words, out of step: no long common run
    started = time.perf_counter()
    diff_words(old, new)
    return time.perf_counter() - started


def test_a_reanswers_word_diff_grows_with_the_answers_not_with_their_product():
    """Finding: `POST /v1/followups/{answer_id}/reanswer` returns `diff_words(old answer, new answer)`, a
    `difflib.SequenceMatcher` with `autojunk=False` over every word and space of both, computed on the request's
    thread while it holds its pooled connection. Its cost is the product of the two lengths when words repeat: 2 s for
    two 8,000-character answers, 35 s for 32,000, hours for a megabyte, and the body limit is 16 MiB. One caller with
    one readable record stores an answer (`POST /v1/answers`) and re-answers it; each such request pins a worker
    thread and the interpreter lock for as long as it runs, and no timeout ends it. Four times the input should cost
    about four times the time (linear) and costs sixteen."""
    _seconds(100)  # warm
    small, large = _seconds(500), _seconds(2000)
    assert large / small < 8, f"4x the answers cost {large / small:.0f}x the time ({small:.2f} s, then {large:.2f} s)"


def _bare_ledger() -> Ledger:
    led = Ledger.__new__(Ledger)
    led.conn = MagicMock()
    return led


def test_an_approvals_note_is_checked_like_a_reason():
    """Finding: `approve_answer` writes its `note` to the event log (`approve`, `detail.note`) and never passes it
    through `_check_reason`, the rule every other free text kept in the log passes (ADR-0019; AA-1 was the same gap for
    a retention requirement's `authority`). An erasure of the answer hashes the events' `reason` and nothing else, so
    "approved for jane.doe@example.com's claim" stays in the log in plaintext after Jane is erased."""
    led = _bare_ledger()
    answer = {"kind": "answer", "status": "active", "valid_to": None}
    with patch.object(Ledger, "_record", return_value=answer), patch.object(Ledger, "_log") as logged:
        with pytest.raises(ReasonError):
            led.approve_answer("a" * 64, "reviewer", note="approved for jane.doe@example.com's claim")
    assert not logged.called


def test_a_revocations_reason_is_checked_like_a_reason():
    """The same gap in `revoke_approval`: its `reason` goes to the event log unchecked. (An erasure of the answer does
    hash this one, by the event's record; one the answer's erasure doesn't reach, an answer about someone else, keeps
    it.)"""
    led = _bare_ledger()
    with patch.object(Ledger, "_log") as logged:
        with pytest.raises(ReasonError):
            led.revoke_approval("a" * 64, "reviewer", "user:jane asked us to withdraw it")
    assert not logged.called


# ------------------------------------------------------------------------------------- with Postgres (unrun)


def _digest_of_rae(led) -> str:
    """A summary built on Rae's ticket and a shared page, queued for a rebuild by the page's retraction (the scenario
    of `tests/test_concurrency.py::test_erasure_scrubs_uris_origins_and_the_rederive_queue`)."""
    a = led.put_source("Rae's laptop was stolen from her flat in Leith", "tickets://rae-laptop", {**L, "subjects": [RAE]})
    b = led.put_source("laptops are replaced after three years", "kb://laptops", L)
    ca, cb = led.derive("chunk", "Rae's laptop was stolen", [a], "split@1"), led.derive("chunk", "laptops", [b], "split@1")
    digest = led.derive("summary", "one theft this quarter (Leith)", [ca, cb], "sum@1")
    led.retract("kb://laptops", "superseded by the note about the theft in Leith")  # queues the digest
    return digest


def test_an_erased_records_queue_row_keeps_no_reason_or_error_in_plaintext(led):
    """Finding (unrun): `rederive_queue` keeps, for a record an erasure reaches, the cascade's reason and a worker's
    error as they were written. `_redact_reasons` hashes that same reason in `status_history` and `events` ("can name
    the person or quote the content") and `_erase_apply` only marks a *pending* row skipped: a row a worker already
    failed (`POST /v1/rederive/{id}` with `error`, or `Ledger.rederive`, which stores the handler's exception text) is
    not touched at all. A handler's exception commonly quotes its input, so the erased content can survive the erasure
    in `rederive_queue.error`; `verify_erasure` looks there only for a pending row and for the identifier itself."""
    digest = _digest_of_rae(led)
    (item,) = led.pending_rederive()
    assert item["record_id"] == digest
    led.complete_rederive(digest, None, error="ValueError: can't summarise \"Rae's laptop was stolen\"")
    led.erase(subject=RAE, reason="GDPR")
    row = led.conn.execute("SELECT reason, error, state FROM rederive_queue WHERE record_id = %s", (digest,)).fetchone()
    assert row is None or "Rae" not in (row["error"] or ""), f"the worker's error survived the erasure: {row['error']!r}"
    assert row is None or "Leith" not in (row["reason"] or ""), f"the cascade's reason survived: {row['reason']!r}"


def test_an_erased_records_pending_queue_row_keeps_no_reason_in_plaintext(led):
    """The same for the row the erasure itself marks skipped: its `reason` is the text `status_history` now holds only
    as a hash."""
    digest = _digest_of_rae(led)
    led.erase(subject=RAE, reason="GDPR")
    row = led.conn.execute("SELECT reason, state FROM rederive_queue WHERE record_id = %s", (digest,)).fetchone()
    history = [h["reason"] for h in led.conn.execute(
        "SELECT reason FROM status_history WHERE record_id = %s AND new_status <> 'erased'", (digest,))]
    assert all("Leith" not in (h or "") for h in history)  # what the erasure does hash
    assert row is None or "Leith" not in (row["reason"] or ""), f"the queue kept it: {row['reason']!r}"


def test_an_erased_answers_approval_note_leaves_the_event_log(led):
    """Finding (unrun): the `approve` event's `note` is neither checked (above) nor redacted: the erasure empties the
    answer's `meta.approval` and hashes the `reason` of the events about it, and the reviewer's note stays."""
    src = led.put_source("Rae's claim: a stolen laptop", "claims://rae/1", {**L, "subjects": [RAE]})
    answer = led.record_answer("is the claim covered?", "yes", [src], "agent@1")
    try:
        led.approve_answer(answer, "reviewer", note="covered: the Leith theft, police reference 4471")
    except ReasonError:
        return  # once the note is checked, a note that names someone is refused before it is logged
    led.erase(subject=RAE, reason="GDPR")
    notes = [e["note"] for e in led.conn.execute(
        "SELECT detail->>'note' AS note FROM events WHERE op = 'approve' AND record_id = %s", (answer,))]
    assert all("Leith" not in (n or "") for n in notes), f"the approval's note survived the erasure: {notes}"
